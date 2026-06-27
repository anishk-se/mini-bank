package com.mini.bank.utility.commands

import akka.actor.typed.ActorRef
import com.mini.bank.utility.responses.BankResponse

sealed trait BankCommand

case class CreateBankAccount(
    user: String,
    currency: String,
    initialBalance: Double,
    replyTo: ActorRef[BankResponse]
) extends BankCommand

case class UpdateBalance(
    id: String,
    currency: String,
    amount: Double,
    replyTo: ActorRef[BankResponse]
) extends BankCommand

case class GetBankAccount(id: String, replyTo: ActorRef[BankResponse]) extends BankCommand
