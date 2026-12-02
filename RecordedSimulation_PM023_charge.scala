import java.time.Instant
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter

import io.gatling.core.Predef._
import org.galaxio.gatling.kafka.Predef._

/**
 * Test de charge du PM023 (sonde HPLMN NetScout) via Kafka.
 *
 * À renseigner avant l'exécution (valeurs marquées avec <...>) :
 *  - bootstrapServers : brokers Kafka, au format host:port (séparés par des virgules).
 *  - topic : topic d'entrée du PM023.
 *  - "security.protocol" : SSL ou SASL_SSL, selon le cluster.
 *  - messagesPerSecond / durationSeconds : débit et durée approuvés.
 *
 * Les certificats et SASL ne sont pas encore configurés. Une fois confirmés,
 * ajouter au Map de kafka.properties : ssl.truststore.location, ssl.truststore.password,
 * ssl.keystore.* (si mTLS) ou sasl.mechanism / sasl.jaas.config.
 *
 * CSV : user-files/data/pm023.csv, avec l'en-tête
 *   imsi,imei_sv,celltype_name,msisdn,cell_id,source_host_ip_address,destination_host_ip_address
 * Le feeder est circular. Le timestamp controlplane_transaction_start_time est généré pour chaque message.
 *
 * Exécution : gatling.bat --simulation RecordedSimulation_PM023_charge.
 */
class RecordedSimulation_PM023_charge extends Simulation {

  // Valeurs de test : à confirmer avec l'équipe avant l'exécution
  val bootstrapServers = "<bootstrap-servers>"
  val topic = "<topic-pm023>"
  val messagesPerSecond = 20.0
  val durationSeconds = 7200

  val kafkaProtocol = kafka.properties(
    Map(
      "bootstrap.servers" -> bootstrapServers,
      "security.protocol" -> "<SSL ou SASL_SSL>",
      "acks" -> "all"
    )
  )

  val timestampFormat = DateTimeFormatter
    .ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS 'UTC'")
    .withZone(ZoneOffset.UTC)

  val scn = scenario("RecordedSimulation_PM023_charge")
    .feed(csv("pm023.csv").circular)
    .exec(session => session.set("eventTime", timestampFormat.format(Instant.now())))
    .exec(
      kafka("PM023 publish NetScout event")
        .topic(topic)
        .send[String, String](
          "#{imsi}",
          """{"cell_id": "#{cell_id}", "celltype_name": "#{celltype_name}", "controlplane_transaction_start_time": "#{eventTime}", "destination_host_ip_address": "#{destination_host_ip_address}", "source_host_ip_address": "#{source_host_ip_address}", "subscriber_id": #{imsi}, "subscriber_msisdn": #{msisdn}, "userequipment_imeisv": "#{imei_sv}"}"""
        )
    )

  setUp(scn.inject(constantUsersPerSec(messagesPerSecond).during(durationSeconds)))
    .protocols(kafkaProtocol)
}
