package com.mini.bank.app

import akka.actor.typed.{ ActorRef, ActorSystem, Behavior }
import akka.actor.typed.scaladsl.Behaviors
import akka.actor.typed.scaladsl.AskPattern._
import akka.http.scaladsl.Http
import akka.util.Timeout
import com.mini.bank.actors.Bank
import com.mini.bank.http.BankRouter
import com.mini.bank.utility.commands.BankCommand

import scala.concurrent.{ ExecutionContext, Future, Await }
import scala.concurrent.duration._
import scala.util.{ Try, Success, Failure }

object BankApp {

  def startHttpServer(bank: ActorRef[BankCommand])(implicit system: ActorSystem[_]): Future[akka.http.scaladsl.Http.ServerBinding] = {
    implicit val ec: ExecutionContext = system.executionContext
    val router                        = new BankRouter(bank)
    val routes                        = router.routes

    val httpBindingFuture = Http().newServerAt("localhost", 8080).bind(routes)
    httpBindingFuture.onComplete {
      case Success(binding) =>
        val address = binding.localAddress
        system.log.info(s"Server online at http://${address.getHostString}:${address.getPort}")
      case Failure(ex)      =>
        system.log.error(s"Failed to bind HTTP server, because: $ex")
        system.terminate()
    }
    httpBindingFuture
  }

  def main(args: Array[String]): Unit = {
    trait RootCommand
    case class RetrieveBankActor(replyTo: ActorRef[ActorRef[BankCommand]]) extends RootCommand

    val rootBehavior: Behavior[RootCommand] = Behaviors.setup { context =>
      val bankActor = context.spawn(Bank(), "bank")
      Behaviors.receiveMessage {
        case RetrieveBankActor(replyTo) =>
          replyTo ! bankActor
          Behaviors.same
      }
    }

    implicit val system: ActorSystem[RootCommand] = ActorSystem(rootBehavior, "BankSystem")
    implicit val timeout: Timeout                 = Timeout(15.seconds)
    implicit val ec: ExecutionContext             = system.executionContext

    val bankActorFuture: Future[ActorRef[BankCommand]] =
      system.ask(replyTo => RetrieveBankActor(replyTo))

    try {
      val bindingFuture = Await.result(
        bankActorFuture.flatMap(startHttpServer),
        30.seconds
      )
      // Keep the main thread alive by blocking on StdIn
      println("Press ENTER to stop the server...")
      scala.io.StdIn.readLine()

      // Graceful shutdown with timeout
      bindingFuture.unbind().foreach { _ =>
        system.log.info("HTTP server unbound, terminating actor system...")
        system.terminate()
      }

      // Wait for the system to terminate with a timeout
      Await.result(system.whenTerminated, 10.seconds)
      system.log.info("Actor system terminated successfully")
    } catch {
      case ex: Exception =>
        system.log.error(s"Error: $ex")
        system.terminate()
    }
  }
}
