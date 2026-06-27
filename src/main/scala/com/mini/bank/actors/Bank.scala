package com.mini.bank.actors

import akka.NotUsed
import akka.actor.typed.scaladsl.{ActorContext, Behaviors}
import akka.actor.typed.{ActorRef, ActorSystem, Behavior, Scheduler, SupervisorStrategy}
import akka.persistence.typed.PersistenceId
import akka.persistence.typed.scaladsl.{Effect, EventSourcedBehavior}
import akka.util.Timeout
import com.mini.bank.utility.commands.{
  BankCommand,
  CreateBankAccount,
  GetBankAccount,
  UpdateBalance
}
import com.mini.bank.utility.events.{BankAccountCreatedByBankEvent, BankEvent}
import com.mini.bank.utility.responses.{
  BankAccountBalanceUpdatedResponse,
  BankResponse,
  GetBankAccountResponse
}
import com.mini.bank.utility.states.BankState

import java.util.UUID
import scala.concurrent.ExecutionContext
import scala.util.Failure
import scala.concurrent.duration._

object Bank {

  // ...existing code...

  // command handler
  def commandHandler(
      context: ActorContext[BankCommand]
  ): (BankState, BankCommand) => Effect[BankEvent, BankState] =
    (state, command) =>
      command match {
        case createCommand @ CreateBankAccount(_, _, _, _) =>
          val id = UUID.randomUUID().toString
          val newBankAccount = context.spawn(PersistentBankAccount(id), id)
          Effect
            .persist(BankAccountCreatedByBankEvent(id))
            .thenReply(newBankAccount)(_ => createCommand)
        case updateCmd @ UpdateBalance(id, _, _, replyTo) =>
          state.accounts.get(id) match {
            case Some(account) =>
              Effect.reply(account)(updateCmd)
            case None =>
              context.log.warn(s"Bank account $id not found for update")
              Effect.reply(replyTo)(
                BankAccountBalanceUpdatedResponse(
                  Failure(new RuntimeException("Bank account cannot be found"))
                )
              )
          }
        case getCmd @ GetBankAccount(id, replyTo) =>
          state.accounts.get(id) match {
            case Some(account) =>
              context.log.debug(s"Retrieving account $id")
              Effect.reply(account)(getCmd)
            case None =>
              context.log.warn(s"Bank account $id not found")
              Effect.reply(replyTo)(GetBankAccountResponse(None))
          }
      }

  // event handler
  def eventHandler(context: ActorContext[BankCommand]): (BankState, BankEvent) => BankState =
    (state, event) =>
      event match {
        case BankAccountCreatedByBankEvent(id) =>
          val account = context
            .child(id) // exists after command handler,
            .getOrElse(
              context.spawn(
                PersistentBankAccount(id),
                id
              )
            ) // does NOT exist in the recovery mode, so needs to be created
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
    ).onPersistFailure(SupervisorStrategy.restartWithBackoff(200.millis, 5.seconds, 0.1))
  }
}
