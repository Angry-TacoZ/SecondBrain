package me.sailex.secondbrain.event

import me.sailex.altoclef.AltoClefController
import me.sailex.altoclef.tasks.LookAtOwnerTask
import me.sailex.secondbrain.util.LogUtil
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference

/**
 * Keeps model-driven NPC commands bounded so failed planning or pathing cannot
 * leave the bot spinning indefinitely on the server thread.
 */
class AgentRuntimeSupervisor(
    private val controller: AltoClefController,
    private val npcName: String,
) {
    private companion object {
        private const val CHECK_INTERVAL_SECONDS = 1L
        private const val HARD_COMMAND_TIMEOUT_MILLIS = 90_000L
        private const val NO_PROGRESS_TIMEOUT_MILLIS = 25_000L
        private const val RECOVERY_COOLDOWN_MILLIS = 10_000L
    }

    private val activeCommand = AtomicReference<CommandState?>()
    private val scheduler: ScheduledExecutorService = Executors.newSingleThreadScheduledExecutor { runnable ->
        Thread(runnable, "secondbrain-agent-supervisor-$npcName").apply {
            isDaemon = true
        }
    }

    @Volatile
    private var cooldownUntilMillis = 0L

    init {
        scheduler.scheduleAtFixedRate(
            ::checkActiveCommand,
            CHECK_INTERVAL_SECONDS,
            CHECK_INTERVAL_SECONDS,
            TimeUnit.SECONDS
        )
    }

    fun canAcceptCommand(): Boolean {
        return System.currentTimeMillis() >= cooldownUntilMillis
    }

    fun beginCommand(command: String) {
        activeCommand.set(CommandState(command, System.currentTimeMillis(), snapshotProgress()))
    }

    fun markCommandFailed(command: String, reason: String) {
        val current = activeCommand.get()
        if (current?.command == command) {
            recover("Command '$command' failed: $reason")
        }
    }

    fun stopService() {
        scheduler.shutdownNow()
    }

    private fun checkActiveCommand() {
        val state = activeCommand.get() ?: return
        val now = System.currentTimeMillis()
        val elapsed = now - state.startedAtMillis

        if (!userTaskIsActive() && elapsed > CHECK_INTERVAL_SECONDS * 1000) {
            activeCommand.compareAndSet(state, null)
            return
        }

        if (elapsed > HARD_COMMAND_TIMEOUT_MILLIS) {
            recover("Command '${state.command}' exceeded ${HARD_COMMAND_TIMEOUT_MILLIS / 1000}s.")
            return
        }

        val snapshot = snapshotProgress()
        if (snapshot != state.lastProgressSnapshot) {
            activeCommand.compareAndSet(state, state.copy(
                lastProgressSnapshot = snapshot,
                lastProgressAtMillis = now
            ))
            return
        }

        if (now - state.lastProgressAtMillis > NO_PROGRESS_TIMEOUT_MILLIS) {
            recover("Command '${state.command}' made no observable progress for ${NO_PROGRESS_TIMEOUT_MILLIS / 1000}s.")
        }
    }

    private fun recover(reason: String) {
        activeCommand.set(null)
        cooldownUntilMillis = System.currentTimeMillis() + RECOVERY_COOLDOWN_MILLIS

        runCatching {
            controller.cancelUserTask()
            controller.runUserTask(LookAtOwnerTask())
        }.onFailure {
            LogUtil.error("Failed to recover stuck NPC '$npcName'.", it)
        }

        LogUtil.error("Recovered NPC '$npcName': $reason")
        LogUtil.debugInChat("NPC '$npcName' paused after a stuck action. It will accept commands again shortly.")
    }

    private fun snapshotProgress(): String {
        return runCatching {
            val task = controller.userTaskChain.currentTask
            val taskTree = task?.taskTree ?: "no-task"
            val statusReport = controller.taskRunner.statusReport ?: "no-status"
            "$taskTree|$statusReport"
        }.getOrElse {
            "snapshot-error:${it.javaClass.name}:${it.message}"
        }
    }

    private fun userTaskIsActive(): Boolean {
        return runCatching {
            controller.userTaskChain.isActive
        }.getOrDefault(false)
    }

    private data class CommandState(
        val command: String,
        val startedAtMillis: Long,
        val lastProgressSnapshot: String,
        val lastProgressAtMillis: Long = startedAtMillis,
    )
}
