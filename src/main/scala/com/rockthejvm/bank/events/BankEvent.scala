package com.rockthejvm.bank.events

sealed trait BankEvent

case class BankAccountCreatedByBankEvent(id: String) extends BankEvent

