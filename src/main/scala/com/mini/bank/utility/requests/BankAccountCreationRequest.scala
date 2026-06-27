package com.mini.bank.utility.requests

import cats.implicits._
import akka.actor.typed.ActorRef
import com.mini.bank.http.Validation._
import com.mini.bank.utility.commands.{BankCommand, CreateBankAccount}
import com.mini.bank.utility.responses.BankResponse

object BankAccountCreationRequest {
  implicit val validator: Validator[BankAccountCreationRequest] =
    new Validator[BankAccountCreationRequest] {
      override def validate(
          request: BankAccountCreationRequest
      ): ValidationResult[BankAccountCreationRequest] = {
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
case class BankAccountCreationRequest(user: String, currency: String, balance: Double) {
  def toCommand(replyTo: ActorRef[BankResponse]): BankCommand =
    CreateBankAccount(user, currency, balance, replyTo)
}
