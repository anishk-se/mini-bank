package com.mini.bank.http

import akka.http.scaladsl.server.Directives._
import akka.actor.typed.{ActorRef, ActorSystem}
import akka.http.scaladsl.model.StatusCodes
import akka.http.scaladsl.model.headers.Location
import io.circe.generic.auto._
import de.heikoseeberger.akkahttpcirce.FailFastCirceSupport._
import akka.actor.typed.scaladsl.AskPattern._
import akka.util.Timeout

import scala.concurrent.Future
import scala.concurrent.duration._
import scala.util.{Failure, Success}
import Validation._
import akka.http.scaladsl.server.Route
import cats.data.Validated.{Invalid, Valid}
import com.mini.bank.utility.commands._
import com.mini.bank.utility.requests.{BankAccountCreationRequest, BankAccountUpdateRequest}
import com.mini.bank.utility.responses._

class BankRouter(bank: ActorRef[BankCommand])(implicit system: ActorSystem[_]) {
  implicit val timeout: Timeout = Timeout(15.seconds)

  private def createBankAccount(request: BankAccountCreationRequest): Future[BankResponse] =
    bank.ask(replyTo => request.toCommand(replyTo))

  private def getBankAccount(id: String): Future[BankResponse] =
    bank.ask(replyTo => GetBankAccount(id, replyTo))

  private def updateBankAccount(
      id: String,
      request: BankAccountUpdateRequest
  ): Future[BankResponse] =
    bank.ask(replyTo => request.toCommand(id, replyTo))

  private def validateRequest[R: Validator](request: R)(routeIfValid: Route): Route =
    validateEntity(request) match {
      case Valid(_) => routeIfValid
      case Invalid(failures) =>
        complete(
          StatusCodes.BadRequest,
          FailureResponse(failures.toList.map(_.errorMessage).mkString(", "))
        )
    }

  val routes: Route = pathPrefix("bank-accounts") {
    pathEndOrSingleSlash {
      post {
        entity(as[BankAccountCreationRequest]) { request =>
          validateRequest(request) {
            onComplete(createBankAccount(request)) {
              case Success(BankAccountCreatedResponse(id)) =>
                respondWithHeader(Location(s"/bank/$id")) {
                  complete(StatusCodes.Created)
                }
              case Success(_) =>
                complete(
                  StatusCodes.InternalServerError,
                  FailureResponse("Unexpected response from bank actor")
                )
              case Failure(ex) =>
                complete(
                  StatusCodes.InternalServerError,
                  FailureResponse(s"Failed to create account: ${ex.getMessage}")
                )
            }
          }
        }
      }
    } ~ path(Segment) { id =>
      get {
        onComplete(getBankAccount(id)) {
          case Success(GetBankAccountResponse(Some(account))) => complete(account)
          case Success(GetBankAccountResponse(None)) =>
            complete(
              StatusCodes.NotFound,
              FailureResponse(s"Bank account $id cannot be found.")
            )
          case Success(_) =>
            complete(
              StatusCodes.InternalServerError,
              FailureResponse("Unexpected response from bank actor")
            )
          case Failure(ex) =>
            complete(
              StatusCodes.InternalServerError,
              FailureResponse(s"Failed to retrieve account: ${ex.getMessage}")
            )
        }
      } ~ put {
        entity(as[BankAccountUpdateRequest]) { request =>
          validateRequest(request) {
            onComplete(updateBankAccount(id, request)) {
              case Success(BankAccountBalanceUpdatedResponse(Success(account))) =>
                complete(account)
              case Success(BankAccountBalanceUpdatedResponse(Failure(ex))) =>
                complete(
                  StatusCodes.BadRequest,
                  FailureResponse(s"${ex.getMessage}")
                )
              case Success(_) =>
                complete(
                  StatusCodes.InternalServerError,
                  FailureResponse("Unexpected response from bank actor")
                )
              case Failure(ex) =>
                complete(
                  StatusCodes.InternalServerError,
                  FailureResponse(s"Failed to update account: ${ex.getMessage}")
                )
            }
          }
        }
      }
    }
  }

}
