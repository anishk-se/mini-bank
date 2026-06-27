package com.mini.bank.utility.states

import akka.actor.typed.ActorRef
import com.mini.bank.utility.commands.BankCommand

case class BankState(accounts: Map[String, ActorRef[BankCommand]])

