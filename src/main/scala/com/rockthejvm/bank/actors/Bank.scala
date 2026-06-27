package com.rockthejvm.bank.actors

import akka.NotUsed
import akka.actor.typed.scaladsl.{ ActorContext, Behaviors }
import akka.actor.typed.{ ActorRef, ActorSystem, Behavior, Scheduler }
import akka.persistence.typed.PersistenceId
import akka.persistence.typed.scaladsl.{ Effect, EventSourcedBehavior }
import akka.util.Timeout
import com.rockthejvm.bank.commands.{ BankCommand, CreateBankAccount, GetBankAccount, UpdateBalance }
import com.rockthejvm.bank.events.{ BankAccountCreatedByBankEvent, BankEvent }
import com.rockthejvm.bank.responses.{ BankAccountBalanceUpdatedResponse, GetBankAccountResponse, BankResponse }
import com.rockthejvm.bank.states.BankState

import java.util.UUID
import scala.concurrent.ExecutionContext
import scala.util.Failure

object Bank {

  // ...existing code...

  // command handler
  def commandHandler(context: ActorContext[BankCommand]): (BankState, BankCommand) => Effect[BankEvent, BankState] =
    (state, command) =>
      command match {
        case createCommand @ CreateBankAccount(_, _, _, _) =>
          val id             = UUID.randomUUID().toString
          val newBankAccount = context.spawn(PersistentBankAccount(id), id)
          Effect
            .persist(BankAccountCreatedByBankEvent(id))
            .thenReply(newBankAccount)(_ => createCommand)
        case updateCmd @ UpdateBalance(id, _, _, replyTo)  =>
          state.accounts.get(id) match {
            case Some(account) =>
              Effect.reply(account)(updateCmd)
            case None          =>
              Effect.reply(replyTo)(BankAccountBalanceUpdatedResponse(
                Failure(new RuntimeException("Bank account cannot be found"))
              )) // failed account search
          }
        case getCmd @ GetBankAccount(id, replyTo)          =>
          state.accounts.get(id) match {
            case Some(account) =>
              Effect.reply(account)(getCmd)
            case None          =>
              Effect.reply(replyTo)(GetBankAccountResponse(None)) // failed search
          }
      }

  // event handler
  def eventHandler(context: ActorContext[BankCommand]): (BankState, BankEvent) => BankState = (state, event) =>
    event match {
      case BankAccountCreatedByBankEvent(id) =>
        val account = context.child(id) // exists after command handler,
          .getOrElse(context.spawn(
            PersistentBankAccount(id),
            id
          )) // does NOT exist in the recovery mode, so needs to be created
          .asInstanceOf[ActorRef[BankCommand]]
        state.copy(state.accounts + (id -> account))
    }

  // behavior
  def apply(): Behavior[BankCommand] = Behaviors.setup { context =>
    EventSourcedBehavior[BankCommand, BankEvent, BankState](
      persistenceId = PersistenceId.ofUniqueId("bank"),
      emptyState = BankState(Map()),
      commandHandler = commandHandler(context),
      eventHandler = eventHandler(context)
    )
  }
}

