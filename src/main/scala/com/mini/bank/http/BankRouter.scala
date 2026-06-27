package com.mini.bank.http

import akka.http.scaladsl.server.Directives._
import akka.actor.typed.{ ActorRef, ActorSystem }
import akka.http.scaladsl.model.StatusCodes
import akka.http.scaladsl.model.headers.Location
import io.circe.generic.auto._
import de.heikoseeberger.akkahttpcirce.FailFastCirceSupport._
import akka.actor.typed.scaladsl.AskPattern._
import akka.util.Timeout

import scala.concurrent.Future
import scala.concurrent.duration._
import scala.util.{ Success, Failure }
import Validation._
import akka.http.scaladsl.server.Route
import cats.data.Validated.{ Invalid, Valid }
import cats.implicits._
import com.mini.bank.utility.commands.{
  BankCommand,
  CreateBankAccount,
  GetBankAccount,
  UpdateBalance
}
import com.mini.bank.utility.responses.{
  BankAccountBalanceUpdatedResponse,
  BankAccountCreatedResponse,
  BankResponse,
  GetBankAccountResponse
}

case class BankAccountCreationRequest(user: String, currency: String, balance: Double) {
  def toCommand(replyTo: ActorRef[BankResponse]): BankCommand =
    CreateBankAccount(user, currency, balance, replyTo)
}

object BankAccountCreationRequest {
  implicit val validator: Validator[BankAccountCreationRequest] =
    new Validator[BankAccountCreationRequest] {
      override def validate(request: BankAccountCreationRequest)
        : ValidationResult[BankAccountCreationRequest] = {
        val userValidation = validateRequired(request.user, "user")
        val currencyValidation = validateRequired(request.currency, "currency")
        val balanceValidation = validateMinimum(request.balance, 0, "balance")
          .combine(validateMinimumAbs(request.balance, 0.01, "balance"))

        (
          userValidation,
          currencyValidation,
          balanceValidation
        ).mapN(BankAccountCreationRequest.apply)
      }
    }
}

case class BankAccountUpdateRequest(currency: String, amount: Double) {
  def toCommand(id: String, replyTo: ActorRef[BankResponse]): BankCommand =
    UpdateBalance(id, currency, amount, replyTo)
}

object BankAccountUpdateRequest {
  implicit val validator: Validator[BankAccountUpdateRequest] =
    new Validator[BankAccountUpdateRequest] {
      override def validate(request: BankAccountUpdateRequest)
        : ValidationResult[BankAccountUpdateRequest] = {
        val currencyValidation = validateRequired(request.currency, "currency")
        val amountValidation = validateMinimumAbs(request.amount, 0.01, "amount")

        (currencyValidation, amountValidation).mapN(BankAccountUpdateRequest.apply)
      }
    }
}

case class FailureResponse(reason: String)

class BankRouter(bank: ActorRef[BankCommand])(implicit system: ActorSystem[_]) {
  implicit val timeout: Timeout = Timeout(15.seconds)

  def createBankAccount(request: BankAccountCreationRequest): Future[BankResponse] =
    bank.ask(replyTo => request.toCommand(replyTo))

  def getBankAccount(id: String): Future[BankResponse] =
    bank.ask(replyTo => GetBankAccount(id, replyTo))

  def updateBankAccount(id: String, request: BankAccountUpdateRequest): Future[BankResponse] =
    bank.ask(replyTo => request.toCommand(id, replyTo))

  def validateRequest[R: Validator](request: R)(routeIfValid: Route): Route =
    validateEntity(request) match {
      case Valid(_) =>
        routeIfValid
      case Invalid(failures) =>
        complete(
          StatusCodes.BadRequest,
          FailureResponse(failures.toList.map(_.errorMessage).mkString(", "))
        )
    }
  /*
    POST /bank/
      Payload: bank account creation request as JSON
      Response:
        201 Created
        Location: /bank/uuid

    GET /bank/uuid
      Response:
        200 OK
        JSON repr of bank account details

        404 Not found

    PUT /bank/uuid
      Payload: (currency, amount) as JSON
      Response:
        1)  200 OK
            Payload: new bank details as JSON
        2)  404 Not found
   */
  val routes: Route =
    pathPrefix("bank-accounts") {
      pathEndOrSingleSlash {
        post {
          // parse the payload
          entity(as[BankAccountCreationRequest]) { request =>
            // validation
            validateRequest(request) {
              /*
                 - convert the request into a Command for the bank actor
                 - send the command to the bank
                 - expect a reply
               */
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
                  system.log.error(s"Error creating bank account: ${ex.getMessage}")
                  complete(
                    StatusCodes.InternalServerError,
                    FailureResponse(s"Failed to create account: ${ex.getMessage}")
                  )
              }
            }
          }
        }
      } ~
        path(Segment) { id =>
          get {
            /*
               - send command to the bank
               - expect a reply
             */
            onComplete(getBankAccount(id)) {
              case Success(GetBankAccountResponse(Some(account))) =>
                complete(account) // 200 OK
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
                system.log.error(s"Error retrieving account $id: ${ex.getMessage}")
                complete(
                  StatusCodes.InternalServerError,
                  FailureResponse(s"Failed to retrieve account: ${ex.getMessage}")
                )
            }
          } ~
            put {
              entity(as[BankAccountUpdateRequest]) { request =>
                // validation
                validateRequest(request) {
                  /*
                       - transform the request to a Command
                       - send the command to the bank
                       - expect a reply
                   */
                  onComplete(updateBankAccount(id, request)) {
                    case Success(BankAccountBalanceUpdatedResponse(Success(account))) =>
                      complete(account)
                    case Success(BankAccountBalanceUpdatedResponse(Failure(ex))) =>
                      complete(StatusCodes.BadRequest, FailureResponse(s"${ex.getMessage}"))
                    case Success(_) =>
                      complete(
                        StatusCodes.InternalServerError,
                        FailureResponse("Unexpected response from bank actor")
                      )
                    case Failure(ex) =>
                      system.log.error(s"Error updating account $id: ${ex.getMessage}")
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
