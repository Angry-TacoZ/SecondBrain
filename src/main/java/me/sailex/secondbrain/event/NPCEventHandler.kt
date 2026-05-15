package me.sailex.secondbrain.event

import com.google.gson.GsonBuilder
import com.google.gson.JsonParseException
import me.sailex.altoclef.AltoClefController
import me.sailex.altoclef.tasks.LookAtOwnerTask
import me.sailex.secondbrain.config.NPCConfig
import me.sailex.secondbrain.constant.Instructions
import me.sailex.secondbrain.context.ContextProvider
import me.sailex.secondbrain.history.ConversationHistory
import me.sailex.secondbrain.history.Message
import me.sailex.secondbrain.llm.LLMClient
import me.sailex.secondbrain.llm.player2.Player2APIClient
import me.sailex.secondbrain.llm.roles.Player2ChatRole
import me.sailex.secondbrain.util.LogUtil
import me.sailex.secondbrain.util.PromptFormatter
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit

class NPCEventHandler(
    private val llmClient: LLMClient,
    private val history: ConversationHistory,
    private val contextProvider: ContextProvider,
    private val controller: AltoClefController,
    private val config: NPCConfig,
): EventHandler {
    companion object {
        private val gson = GsonBuilder()
            .setLenient()
            .create()
    }

    private val executorService: ThreadPoolExecutor = ThreadPoolExecutor(
        1, 1, 0L, TimeUnit.MILLISECONDS,
        ArrayBlockingQueue(10),
        ThreadPoolExecutor.DiscardPolicy()
    )
    private val runtimeSupervisor = AgentRuntimeSupervisor(controller, config.npcName)

    /**
     * Processes an event asynchronously by allowing call actions from llm using the specified prompt.
     * Saves the prompt and responses in conversation history.
     *
     * @param prompt prompt of a user or system e.g. chatmessage of a player
     */
    override fun onEvent(prompt: String) {
        CompletableFuture.runAsync({
            LogUtil.info("onEvent: $prompt")

            val formattedPrompt: String = PromptFormatter.format(prompt,contextProvider.buildContext())

            history.add(Message(formattedPrompt, Player2ChatRole.USER.toString().lowercase()))
            val response = llmClient.chat(history.latestConversations)
            history.add(response)

            val parsedMessage = parse(response.message)
            val command = parsedMessage.command?.trim().orEmpty()
            val message = parsedMessage.message?.trim().orEmpty()

            if (command.isNotEmpty()) {
                val succeeded = execute(command)
                if (!succeeded) {
                    return@runAsync
                }
            }

            //prevent printing multiple times the same when llm is running in command syntax errors
            if (message.isNotEmpty() && message != history.getLastMessage()) {
                if (llmClient is Player2APIClient && config.isTTS) {
                    llmClient.startTextToSpeech(message)
                } else {
                    controller.controllerExtras.chat(message)
                }
            } else if (command.isEmpty() && message.isEmpty()) {
                throw CustomEventException(
                    "The selected model returned neither a usable command nor a message. Please try a more capable model or adjust the prompt.",
                    IllegalStateException("Missing command and message in LLM response")
                )
            }
        }, executorService)
            .exceptionally {
                LogUtil.debugInChat("Could not generate a response: " + buildErrorMessage(it))
                LogUtil.error("Error occurred handling event: $prompt", it)
                null
            }
    }

    override fun stopService() {
        runtimeSupervisor.stopService()
        executorService.shutdownNow()
    }

    override fun queueIsEmpty(): Boolean {
        return executorService.queue.isEmpty()
    }

    //TODO: refactor this into own class
    private fun parse(content: String): CommandMessage {
        val cleanedContent = sanitizeResponse(content)
        return try {
            parseContent(cleanedContent)
        } catch (_: JsonParseException) {
            val extractedJson = extractJsonObject(cleanedContent)
            try {
                parseContent(extractedJson)
            } catch (e: JsonParseException) {
                throw CustomEventException("The selected model may be too small to understand the context or to reliably produce valid JSON. " +
                        "Please switch to a larger or more capable LLM model.", e)
            }
        }
    }

    private fun parseContent(content: String): CommandMessage {
        return gson.fromJson(content, CommandMessage::class.java)
    }

    private fun sanitizeResponse(content: String): String {
        return content
            .replace("```json", "", ignoreCase = true)
            .replace("```", "")
            .trim()
    }

    private fun extractJsonObject(content: String): String {
        val startIndex = content.indexOf('{')
        if (startIndex == -1) {
            return content
        }

        var depth = 0
        for (index in startIndex until content.length) {
            when (content[index]) {
                '{' -> depth++
                '}' -> {
                    depth--
                    if (depth == 0) {
                        return content.substring(startIndex, index + 1)
                    }
                }
            }
        }

        return content.substring(startIndex)
    }

    fun execute(command: String): Boolean {
        if (command.isBlank()) {
            LogUtil.info("Skipping blank command returned by model.")
            return true
        }

        if (!runtimeSupervisor.canAcceptCommand()) {
            LogUtil.info("Skipping command while NPC '${config.npcName}' is recovering from a stuck action.")
            return false
        }

        var successful = true
        val cmdExecutor = controller.commandExecutor
        val commandWithPrefix = if (cmdExecutor.isClientCommand(command)) {
            command
        } else {
            cmdExecutor.commandPrefix + command
        }
        runtimeSupervisor.beginCommand(commandWithPrefix)
        cmdExecutor.execute(commandWithPrefix, {
            controller.runUserTask(LookAtOwnerTask())
//            if (queueIsEmpty()) {
//                //this.onEvent(Instructions.COMMAND_FINISHED_PROMPT.format(commandWithPrefix))
//            }
        }, {
            successful = false
            runtimeSupervisor.markCommandFailed(commandWithPrefix, it.message ?: "Unknown command error")
            this.onEvent(Instructions.COMMAND_ERROR_PROMPT.format(commandWithPrefix, it.message))
            LogUtil.error("Error executing command: $commandWithPrefix", it)
        })
        return successful
    }

    data class CommandMessage(
        val command: String? = null,
        val message: String? = ""
    )

    private fun buildErrorMessage(exception: Throwable): String? {
        val chain = generateSequence(exception) { it.cause }
        val custom = chain.filterIsInstance<CustomEventException>().firstOrNull()
        if (custom != null) {
            return custom.message
        }
        return generateSequence(exception) { it.cause }.last().message
    }

}
