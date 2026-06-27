package com.mini.bank.utility.responses

import com.mini.bank.utility.states.BankAccount
import scala.util.Try

sealed trait BankResponse

case class BankAccountCreatedResponse(id: String) extends BankResponse

case class BankAccountBalanceUpdatedResponse(maybeBankAccount: Try[BankAccount])
    extends BankResponse

case class GetBankAccountResponse(maybeBankAccount: Option[BankAccount]) extends BankResponse

case class FailureResponse(reason: String)
