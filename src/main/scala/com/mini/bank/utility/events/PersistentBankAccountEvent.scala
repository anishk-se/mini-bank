package com.mini.bank.utility.events

import com.mini.bank.utility.states.BankAccount

sealed trait PersistentBankAccountEvent

case class BankAccountCreatedEvent(bankAccount: BankAccount) extends PersistentBankAccountEvent

case class BalanceUpdatedEvent(amount: Double) extends PersistentBankAccountEvent

