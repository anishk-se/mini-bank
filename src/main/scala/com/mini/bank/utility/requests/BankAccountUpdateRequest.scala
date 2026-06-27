package com.mini.bank.utility.requests

import cats.implicits._
import akka.actor.typed.ActorRef
import com.mini.bank.http.Validation.{
  ValidationResult,
  Validator,
  validateMinimumAbs,
  validateRequired
}
import com.mini.bank.utility.commands.{BankCommand, UpdateBalance}
import com.mini.bank.utility.responses.BankResponse

object BankAccountUpdateRequest {
  implicit val validator: Validator[BankAccountUpdateRequest] =
    new Validator[BankAccountUpdateRequest] {
      override def validate(
          request: BankAccountUpdateRequest
      ): ValidationResult[BankAccountUpdateRequest] = {
        val currencyValidation = validateRequired(request.currency, "currency")
        val amountValidation = validateMinimumAbs(request.amount, 0.01, "amount")

        (currencyValidation, amountValidation).mapN(BankAccountUpdateRequest.apply)
      }
    }
}
case class BankAccountUpdateRequest(currency: String, amount: Double) {
  def toCommand(id: String, replyTo: ActorRef[BankResponse]): BankCommand =
    UpdateBalance(id, currency, amount, replyTo)
}
