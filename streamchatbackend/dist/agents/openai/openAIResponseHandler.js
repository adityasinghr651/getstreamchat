"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.OpenAIResponseHandler = void 0;
// Stream Chat SDK ke types import kiye (yeh chat service handle karne ke liye hai, jaise channel, messages, events wagaira)
// ---- OpenAIResponseHandler Class ----
class OpenAIResponseHandler {
    constructor(openai, // OpenAI ka client (API se baat karne ke liye)
    openAiThread, // OpenAI Thread (conversation context)
    assistantStream, // Stream jo OpenAI events bhejta hai
    chatClient, // Stream Chat client (frontend ke saath sync)
    channel, // Stream Chat ka specific channel
    message, // Chat me jis message ke liye AI response aa raha hai
    onDispose // Cleanup function jab kaam khatam ho
    ) {
        this.openai = openai;
        this.openAiThread = openAiThread;
        this.assistantStream = assistantStream;
        this.chatClient = chatClient;
        this.channel = channel;
        this.message = message;
        this.onDispose = onDispose;
        // Class ke andar kuch private properties banayi gayi hai jo run ke dauran track rakhti hai
        this.message_text = ""; // AI ke response ka text chunks ko store karne ke liye
        this.chunk_counter = 0; // Kitne chunks aaye hain, uska counter
        this.run_id = ""; // OpenAI ke "run" ko identify karne ke liye ek unique ID
        this.is_done = false; // Track karne ke liye ki process complete hua ya nahi
        this.last_update_time = 0; // Last baar kab message update kiya gaya (timestamp)
        // ---- Main Run Method ----
        this.run = async () => {
            const { cid, id: message_id } = this.message; // message ka channel ID aur message ID nikala
            let isCompleted = false; // Flag ki abhi run khatam hua ya nahi
            let toolOutputs = []; // Agar AI tools ko call kare (jaise web search), uske outputs ko store karne ke liye
            let currentStream = this.assistantStream; // Pehle se diya gaya assistant stream
            try {
                while (!isCompleted) { // Jab tak AI ka kaam complete nahi hota tab tak loop chalega
                    for await (const event of currentStream) { // Har event stream se receive hoga (async iterator)
                        this.handleStreamEvent(event); // Har event ko alag function me handle karte hain
                        // Agar AI tool use karna chahta hai (jaise web search)
                        if (event.event === "thread.run.requires_action" &&
                            event.data.required_action?.type === "submit_tool_outputs") {
                            this.run_id = event.data.id; // Run ID store kar liya
                            await this.channel.sendEvent({
                                type: "ai_indicator.update", // Frontend ko notify kar rahe ki AI external sources use kar raha hai
                                ai_state: "AI_STATE_EXTERNAL_SOURCES",
                                cid: cid,
                                message_id: message_id,
                            });
                            // AI ne bola ki mujhe kuch tools chahiye
                            const toolCalls = event.data.required_action.submit_tool_outputs.tool_calls;
                            toolOutputs = []; // tool outputs reset
                            // Har ek tool call process karo
                            for (const toolCall of toolCalls) {
                                if (toolCall.function.name === "web_search") {
                                    try {
                                        const args = JSON.parse(toolCall.function.arguments); // Tool ke arguments parse karo
                                        const searchResult = await this.performWebSearch(args.query); // Web search perform karo
                                        toolOutputs.push({
                                            tool_call_id: toolCall.id, // tool call ki ID
                                            output: searchResult, // Search ka result
                                        });
                                    }
                                    catch (e) {
                                        console.error("Error parsing tool arguments or performing web search", e);
                                        // Agar tool fail ho gaya toh ek error message output karenge
                                        toolOutputs.push({
                                            tool_call_id: toolCall.id,
                                            output: JSON.stringify({ error: "failed to call tool" }),
                                        });
                                    }
                                }
                            }
                            // Abhi tool ke outputs mil gaye toh loop break karenge aur submit karenge
                            break;
                        }
                        // Agar run complete ho gaya
                        if (event.event === "thread.run.completed") {
                            isCompleted = true;
                            break;
                        }
                        // Agar run fail ho gaya
                        if (event.event === "thread.run.failed") {
                            isCompleted = true;
                            await this.handleError(new Error(event.data.last_error?.message ?? "Run failed"));
                            break;
                        }
                    }
                    if (isCompleted) {
                        break; // While loop tod do
                    }
                    // Agar tool outputs mil gaye toh unko OpenAI ko bhejna hai
                    if (toolOutputs.length > 0) {
                        currentStream = this.openai.beta.threads.runs.submitToolOutputsStream(this.openAiThread.id, this.run_id, { tool_outputs: toolOutputs });
                        toolOutputs = []; // Reset kar diya
                    }
                }
            }
            catch (error) {
                // Agar run ke dauran koi error aata hai toh log karo aur handleError call karo
                console.error("An error occurred during the run:", error);
                await this.handleError(error);
            }
            finally {
                // Chahe success ho ya error, dispose hamesha run hoga
                await this.dispose();
            }
        };
        // ---- Cleanup method ----
        this.dispose = async () => {
            if (this.is_done) {
                return;
            }
            this.is_done = true; // Mark done
            this.chatClient.off("ai_indicator.stop", this.handleStopGenerating); // Event listener hatao
            this.onDispose(); // Custom cleanup function call karo
        };
        // ---- Jab user "stop generating" bolta hai ----
        this.handleStopGenerating = async (event) => {
            if (this.is_done || event.message_id !== this.message.id) {
                return; // Agar already done hai ya galat message id hai toh kuch mat karo
            }
            console.log("Stop generating for message", this.message.id);
            if (!this.openai || !this.openAiThread || !this.run_id) {
                return; // Agar OpenAI setup hi nahi hai toh kuch mat karo
            }
            try {
                // Yaha error aa raha tha (tumhara pehla issue), kyunki run_id ko object ke andar bhejna hai
                await this.openai.beta.threads.runs.cancel(this.openAiThread.id, { run_id: this.run_id });
            }
            catch (e) {
                console.error("Error cancelling run", e);
            }
            // Frontend ko bata do ki AI ko clear kar do
            await this.channel.sendEvent({
                type: "ai_indicator.clear",
                cid: this.message.cid,
                message_id: this.message.id,
            });
            await this.dispose();
        };
        // ---- Har stream event handle karne ke liye ----
        this.handleStreamEvent = (event) => {
            const { cid, id } = this.message;
            // Jab naya run start hota hai
            if (event.event === "thread.run.created") {
                this.run_id = event.data.id;
                // Jab AI ek naya text chunk bhejta hai
            }
            else if (event.event === "thread.message.delta") {
                const textDelta = event.data.delta.content?.[0];
                if (textDelta?.type === "text" && textDelta.text) {
                    this.message_text += textDelta.text.value || ""; // Text append karte jao
                    const now = Date.now();
                    // Har 1 second me message update karna
                    if (now - this.last_update_time > 1000) {
                        this.chatClient.partialUpdateMessage(id, {
                            set: { text: this.message_text },
                        });
                        this.last_update_time = now;
                    }
                    this.chunk_counter += 1; // Chunk counter increment
                }
                // Jab message completely generate ho gaya
            }
            else if (event.event === "thread.message.completed") {
                this.chatClient.partialUpdateMessage(id, {
                    set: {
                        text: event.data.content[0].type === "text"
                            ? event.data.content[0].text.value
                            : this.message_text,
                    },
                });
                this.channel.sendEvent({
                    type: "ai_indicator.clear", // Frontend ko notify karo ki AI ka kaam ho gaya
                    cid: cid,
                    message_id: id,
                });
                // Jab ek step start hota hai (jaise text generation start)
            }
            else if (event.event === "thread.run.step.created") {
                if (event.data.step_details.type === "message_creation") {
                    this.channel.sendEvent({
                        type: "ai_indicator.update",
                        ai_state: "AI_STATE_GENERATING",
                        cid: cid,
                        message_id: id,
                    });
                }
            }
        };
        // ---- Agar koi error aata hai toh ----
        this.handleError = async (error) => {
            if (this.is_done) {
                return;
            }
            await this.channel.sendEvent({
                type: "ai_indicator.update",
                ai_state: "AI_STATE_ERROR",
                cid: this.message.cid,
                message_id: this.message.id,
            });
            await this.chatClient.partialUpdateMessage(this.message.id, {
                set: {
                    text: error.message ?? "Error generating the message",
                    message: error.toString(),
                },
            });
            await this.dispose();
        };
        // ---- Web Search tool implementation ----
        this.performWebSearch = async (query) => {
            const TAVILY_API_KEY = process.env.TAVILY_API_KEY; // Env se API key le raha hai
            if (!TAVILY_API_KEY) {
                return JSON.stringify({
                    error: "Web search is not available. API key not configured.",
                });
            }
            console.log(`Performing web search for: "${query}"`);
            try {
                // Tavily API ko call kar raha hai
                const response = await fetch("https://api.tavily.com/search", {
                    method: "POST",
                    headers: {
                        "Content-Type": "application/json",
                        Authorization: `Bearer ${TAVILY_API_KEY}`,
                    },
                    body: JSON.stringify({
                        query: query,
                        search_depth: "advanced",
                        max_results: 5,
                        include_answer: true,
                        include_raw_content: false,
                    }),
                });
                // Agar API fail ho gayi
                if (!response.ok) {
                    const errorText = await response.text();
                    console.error(`Tavily search failed for query "${query}":`, errorText);
                    return JSON.stringify({
                        error: `Search failed with status: ${response.status}`,
                        details: errorText,
                    });
                }
                // Agar successful hua toh response JSON return karo
                const data = await response.json();
                console.log(`Tavily search successful for query "${query}"`);
                return JSON.stringify(data);
            }
            catch (error) {
                // Agar network ya code error ho gaya
                console.error(`An exception occurred during web search for "${query}":`, error);
                return JSON.stringify({
                    error: "An exception occurred during the search.",
                    message: error instanceof Error ? error.message : "Unknown error",
                });
            }
        };
        // Jaise hi class create hoti hai, ek event listener register karte hain
        this.chatClient.on("ai_indicator.stop", this.handleStopGenerating);
        // "ai_indicator.stop" event aayega jab user bol de ki AI ko stop karna hai
    }
}
exports.OpenAIResponseHandler = OpenAIResponseHandler;
//# sourceMappingURL=openAIResponseHandler.js.map