package com.mini.bank.utility.events

sealed trait BankEvent

case class BankAccountCreatedByBankEvent(id: String) extends BankEvent

