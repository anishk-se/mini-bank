package com.rockthejvm.bank.states

import akka.actor.typed.ActorRef
import com.rockthejvm.bank.commands.BankCommand

case class BankState(accounts: Map[String, ActorRef[BankCommand]])

