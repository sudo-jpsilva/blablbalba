import java.time.Instant
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter

import com.rabbitmq.client.ConnectionFactory
import io.gatling.core.Predef._
import org.galaxio.gatling.amqp.Predef._

/**
 * Test de charge du PM024 (sonde VPLMN NetScout) via AMQP.
 *
 * À renseigner avant l'exécution (valeurs marquées avec <...>) :
 *  - exchangeName / routingKey : exchange et routing key de destination du PM024.
 *  - setHost / setVirtualHost / setUsername : broker AMQP et identifiant.
 *  - setPort : 5671 par défaut (TLS).
 *  - messagesPerSecond / durationSeconds : débit et durée approuvés.
 *
 * Le mot de passe n'est pas dans le script : définir la variable d'environnement PM024_AMQP_PASSWORD sur la machine Gatling.
 *
 * CSV : user-files/data/pm024.csv, avec l'en-tête
 *   imsi,msisdn,sccp_calling,sccp_called,message_name
 * Le feeder est circular. Le timestamp controlplane_transaction_start_time est généré pour chaque message.
 *
 * La confirmation de publication ne garantit pas le routage vers la file. Vérifier le routage séparément.
 *
 * Exécution : gatling.bat --simulation RecordedSimulation_PM024_charge.
 */
class RecordedSimulation_PM024_charge extends Simulation {

  // Valeurs de test : à confirmer avec l'équipe avant l'exécution
  val messagesPerSecond = 20.0
  val durationSeconds = 7200
  val exchangeName = "<exchange-pm024>"
  val routingKey = "<routing-key-pm024>"

  val connectionFactory = new ConnectionFactory()
  connectionFactory.setHost("<host-amqp>")
  connectionFactory.setPort(5671)
  connectionFactory.setVirtualHost("<vhost>")
  connectionFactory.setUsername("<utilizador>")
  connectionFactory.setPassword(sys.env.getOrElse("PM024_AMQP_PASSWORD", throw new IllegalArgumentException("Missing environment variable: PM024_AMQP_PASSWORD")))
  connectionFactory.useSslProtocol()

  val amqpProtocol = amqp
    .connectionFactory(connectionFactory)
    .usePersistentDeliveryMode
    .usePublisherConfirms

  val timestampFormat = DateTimeFormatter
    .ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS 'UTC'")
    .withZone(ZoneOffset.UTC)

  val scn = scenario("RecordedSimulation_PM024_charge")
    .feed(csv("pm024.csv").circular)
    .exec(session => session.set("eventTime", timestampFormat.format(Instant.now())))
    .exec(
      amqp("PM024 publish NetScout event").publish
        .directExchange(exchangeName, routingKey)
        .textMessage(
          """{"subscriber_id": #{imsi}, "controlplane_transaction_start_time": "#{eventTime}", "subscriber_msisdn": #{msisdn}, "sccp_calling_address_str": "#{sccp_calling}", "sccp_called_address_str": "#{sccp_called}", "message_name": "#{message_name}"}"""
        )
        .contentType("application/json")
        .contentEncoding("UTF-8")
    )

  setUp(scn.inject(constantUsersPerSec(messagesPerSecond).during(durationSeconds)))
    .protocols(amqpProtocol)
}
