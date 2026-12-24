# Directory listings: the one-click buttons

A listing in Claude's directory and one in OpenAI's plugin directory give each app a real one-click button. OpenAI's
covers ChatGPT and Codex. The pages below must be public first (merge the rebrand to `main`).

## Claude

Needs a paid Claude plan. Add the connector to your own Claude and try each tool, then open
<https://claude.ai/directory/manage>, **Submit new**, **MCP connector**.

| Field | Value |
|---|---|
| Server URL | `https://mcp.adaad.org/mcp` |
| Name | Pakistan Data Atlas |
| One-liner | Look up and query official statistics on Pakistan, with sources and caveats. |
| Description | `longDescription` in [openai/plugin.json](openai/plugin.json) |
| Documentation | https://darbar.adaad.org/connect.html |
| Privacy policy | https://darbar.adaad.org/privacy.html |
| Support | https://github.com/hibasameen/datadarbar/issues |
| Icon | [openai/assets/logo.png](openai/assets/logo.png) |
| URL slug | `pakistan-data-atlas` (permanent once published) |
| Use cases | District facts and rankings; census, trade, budget and GDP questions; checking a figure's source and caveats |
| Before connecting | Nothing: no account or plan |
| Reads or writes | Reads only |
| Sign-in | None |
| Data handling | Our own API over published statistics. No personal health data, no sponsored content |

## OpenAI (ChatGPT and Codex)

1. Verify your identity at <https://platform.openai.com/settings/organization/general>, as an individual to publish under your own name.
2. Record a short video of the five positive test cases in `openai/plugin.json`, and put it at a link reviewers can open.
3. Make the package: `cd connector/listing/openai && zip -r ../../dist/pakistan-data-atlas-openai.zip . -x '*.DS_Store' 'Icon*' '*/Icon*'`
4. Open <https://platform.openai.com/plugins>, start a submission with a remote MCP server, and upload the package.
5. It gives a code to prove we own the address. Publish it with
   `fly secrets set ATLAS_OPENAI_CHALLENGE=THE_CODE -a pakistan-data-atlas`, then select **Verify Domain**.
6. Select **Scan Tools**. Every tool is read-only, not destructive and not open-world: it runs a capped `SELECT` over a fixed set of published tables.
7. Add the video link, submit, and publish once approved.

The test-case answers were checked against the 2026-12-19 release. Check them again if the data changes first.

## After approval

Put each listing's link on the home page (`scripts/build_landing.py`) and `app/connect.html`.
