# Setup

 1. SDK installed — google.golang.org/genai v1.81.0 in your go.mod (marked // indirect until your code imports it; go mod tidy will
 promote it). Repo still builds: go build ./... → OK.

 2. API key — GEMINI_API_KEY was already set (53 chars) and validated against the live API. No action needed.

 3. Agent resources — both added:
 - gemini-api-dev skill → ~/.omp/agent/skills/gemini-api-dev/ (SKILL.md + migration reference; loads in future sessions)
 - Docs MCP server → mounted as geminiDocs, live now with gemini_search_docs / gemini_get_doc

 4. Test call — client.Interactions.Create via Go SDK, completed in 2.9s:

```
Interaction ID: v1_ChdUblVYYThIeEtJeUN1TVlQd042NHFBWRIXVG5VWGE4SHhLSXlDdU1ZUHdONjRxQVk
Status: completed
Model: gemini-3.5-flash-lite
--- reply ---
AI finds patterns in massive amounts of data to make predictions or decisions.
```

 One catch on "latest models" — your key is on the Free Tier, and the Gemini 4 family is gated:

 ┌──────────────────────────────────┬─────────────────────────────────────────────────────┐
 │ Model                            │ Result on your key                                  │
 ├──────────────────────────────────┼─────────────────────────────────────────────────────┤
 │ gemini-4-hydrogen (docs default) │ 503 "high demand" — SDK retried ~2 min then failed  │
 ├──────────────────────────────────┼─────────────────────────────────────────────────────┤
 │ gemini-4-carbon                  │ Free tier limit: 0 input tokens/min → needs billing │
 ├──────────────────────────────────┼─────────────────────────────────────────────────────┤
 │ gemini-4-neon                    │ Free tier limit: 0 requests/day → needs billing     │
 ├──────────────────────────────────┼─────────────────────────────────────────────────────┤
 │ gemini-3.5-flash-lite            │ ✅ works (used for the test above)                  │
 └──────────────────────────────────┴─────────────────────────────────────────────────────┘

 To use Gemini 4 models you'd need to enable billing at ai.dev/rate-limit (https://ai.dev/rate-limit). Also note: the SDK's model
 constants predate Gemini 4, so use gaos_interactions.Model("gemini-4-hydrogen") (plain string type) rather than a constant.