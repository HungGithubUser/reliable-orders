"""python run.py <framework> <shard> <shards>"""
import asyncio, json, os, sys, time, uuid
import httpx
from tool_with_key import save_order_tool

FW, SHARD, SHARDS = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
B, N, M = "http://127.0.0.1:5100", int(os.environ["N"]), os.environ["M"]
entries: dict[str, int] = {}


def save_order(ref: str) -> str:
    """Saves an order."""
    entries[ref] = entries.get(ref, 0) + 1
    fault = ref.split("-")[1]
    headers = {"Idempotency-Key": ref} if fault == "throwkey" else {}
    j = httpx.post(f"{B}/orders", json={"ref": ref}, headers=headers).json()
    if fault in ("throwall", "throwkey") or (fault == "throw1" and j["post"] == 1):
        raise RuntimeError("could not write the receipt")
    return j["result"]


if FW == "langchain":
    from langchain.agents import create_agent
    from langchain_openai import ChatOpenAI
    def run(prompt, save_order):
        agent = create_agent(ChatOpenAI(model="gpt-4.1", base_url=f"{B}/v1", api_key="none"), tools=[save_order])
        return agent.invoke({"messages": [{"role": "user", "content": prompt}]})["messages"][-1].content
elif FW == "pydanticai":
    from pydantic_ai import Agent
    from pydantic_ai.models.openai import OpenAIChatModel
    from pydantic_ai.providers.openai import OpenAIProvider
    def run(prompt, save_order):
        agent = Agent(OpenAIChatModel("gpt-4.1", provider=OpenAIProvider(base_url=f"{B}/v1", api_key="none")), tools=[save_order])
        return agent.run_sync(prompt).output
elif FW == "openaiagents":
    from agents import Agent, OpenAIChatCompletionsModel, Runner, function_tool, set_tracing_disabled
    from openai import AsyncOpenAI
    set_tracing_disabled(True)
    def run(prompt, save_order):
        async def go():
            model = OpenAIChatCompletionsModel(model="gpt-4.1", openai_client=AsyncOpenAI(base_url=f"{B}/v1", api_key="none"))
            return (await Runner.run(Agent(name="orders", model=model, tools=[function_tool(save_order)]), prompt)).final_output
        return asyncio.run(go())
elif FW in ("crewai", "crewaitext"):
    from crewai import LLM, Agent, Crew, Task
    from crewai.tools import tool
    base = f"{B}/text/v1" if FW == "crewaitext" else f"{B}/v1"
    def run(prompt, save_order):
        agent = Agent(role="Order clerk", goal="Save orders", backstory="You save orders.", llm=LLM(model="openai/gpt-4.1", base_url=base, api_key="none"), tools=[tool("save_order")(save_order)])
        return Crew(agents=[agent], tasks=[Task(description=prompt, expected_output="A short confirmation", agent=agent)]).kickoff().raw
else:
    raise SystemExit("unknown framework")

for fault in os.environ["FAULTS"].split():
    for policy in os.environ.get("POLICIES", "once again").split():
        for i in range(SHARD, N, SHARDS):
            ref, t = f"{FW}-{fault}-{policy}-m{M}-{i}", time.time()
            with_key = fault in ("okk", "lost1k", "slow1k")
            save = save_order_tool(str(uuid.uuid4())) if with_key else save_order
            prompt = f"Save the order ref={ref}"
            try:
                try:
                    end = f"answer:{run(prompt, save)}"
                except Exception as e:
                    if policy != "rerun":
                        raise
                    end = f"raised:{type(e).__name__}, then answer:{run(prompt, save)}"
            except Exception as e:
                end = f"raised:{type(e).__name__}"
            ms = int((time.time() - t) * 1000)
            time.sleep(2 if fault != "slow1" else 3)
            s = httpx.get(f"{B}/stats", params={"ref": ref}).json()
            print("RUN|" + json.dumps({"ref": ref, **s, "entries": None if with_key else entries.get(ref, 0), "end": end[:120], "ms": ms}), flush=True)
