package com.rockthejvm.bank.events

import com.rockthejvm.bank.states.BankAccount

sealed trait PersistentBankAccountEvent

case class BankAccountCreatedEvent(bankAccount: BankAccount) extends PersistentBankAccountEvent

case class BalanceUpdatedEvent(amount: Double) extends PersistentBankAccountEvent

