-- This plugin owns the /tasks picker over the subagents spawned here:
-- picker.lua registers the command and the keymap when this file is loaded, so
-- the two cannot be enabled apart and left pointing at each other's absence.
--
-- With `[agent.runs] enabled` the subagent is a native one-shot run: the hub
-- owns its slot (`max_agents`), queue, stop and journal, and `/runs` shows it.
-- This plugin then only translates the `task` call into `spawn` + `wait` and
-- the result back. The Lua session path stays for when runs are off, and for
-- `allow_model`, whose exact model spec the native `spawn` has no field for.

local ToolView = require("maki.tool_view")
local output_limits = require("maki.output_limits")
require("jobs")
require("picker")
require("stop")

local Runner = require("runner")
-- Steering is for parents that chose background delegation, the rest should
-- not pay for the tool's definition.
if Runner.allow_background then
  require("message")
end

local DEFAULT_OUTPUT_LINES = 3
-- A task waiting for a slot has no subagent yet, so this is the one frame the
-- plugin draws on the card itself.
local WAIT_MARK = "○ "
local WAIT_TEXT = "waiting for a free subagent slot"
local WAIT_FRAME = { { { WAIT_MARK, "dim" }, { WAIT_TEXT, "dim" } } }
local MOVED_RECEIPT = "Subagent %s"
-- The runtime tail names task_stop beside the id tag; the plugin's own line
-- anchors task_message there, where the model first learns the id.
local STEER_NOTE = ". Message it with task_message while it runs"
local FOREGROUND_NOTE = "[Could not start in the background (%s). Ran in the foreground.]"

local failed = {}
local CONTINUE = "Continue the original task from where you stopped."
local RESUME_HINT =
  '\n\nAfter the problem clears, call task with {"resume":%q, "description":"resume","prompt":"new instructions"}. `description` is ignored; use `prompt` for new instructions.'
local NO_CHECKPOINT = "No failed task to resume with id %s in this chat."

maki.api.create_autocmd("SessionEnd", {
  callback = function(ev)
    failed[ev.data.session_id] = nil
  end,
})

local description = [[Launch an autonomous subagent to perform tasks independently. Best combined with batch.

Subagent types (set via `subagent_type`):
- `research` (default): Read-only tools. For codebase exploration or gathering context.
- `general`: Full tool access. For delegating implementation work.

Notes:
1. Launch multiple tasks concurrently when possible.
2. The agent's result is not visible to the user. Summarize it in your response.
3. New tasks start fresh. Include any context they need in the prompt.
4. Tell it to return concise summaries with file:line refs, not full file contents.
5. A subagent runs until it is done; it is stopped at its time limit and then reports
   only partial output. The limit is the session maximum unless you set timeout_secs.
]]

local examples = {
  {
    description = "Find auth middleware",
    prompt = "Search the codebase for authentication middleware. Return file paths and a summary of how auth is implemented.",
    model_tier = "weak",
  },
}

-- Standalone runs render markdown on the Rust side (format = "markdown").
-- This mirrors it for restore, batch children and a row that drew a card.
local function result_body(output, is_error, ctx)
  local tol = ctx:tool_output_lines()
  return ToolView.restore_markdown(output, is_error, {
    max_lines = (tol and tol.task) or DEFAULT_OUTPUT_LINES,
    keep = "head",
    max_line_bytes = output_limits.DEFAULT_MAX_LINE_BYTES,
  })
end

-- The native path: the hub runs the subagent, so the model sees one run and
-- the transcript lives with it. `Runner` owns the session path; this only
-- speaks the hub's language.
local function delegate(input, ctx, subagent_type)
  local output_schema = input.output_schema
  if output_schema then
    if (output_schema.type or "object") ~= "object" then
      return { llm_output = Runner.errors.schema_root, is_error = true }
    end
    output_schema.type = "object"
  end
  local thinking = input.thinking
  if thinking ~= nil and type(thinking) ~= "string" then
    thinking = tostring(thinking)
  end
  local background = input.background == true
  -- 0 asks the hub for the session maximum. The default agent timeout is
  -- 30 minutes, and a subagent that hits it stops with only partial output,
  -- so a task the model knows to be long must not inherit that cap silently.
  local timeout_secs = input.timeout_secs
  if timeout_secs ~= nil then
    timeout_secs = math.floor(tonumber(timeout_secs) or 0)
    if timeout_secs < 0 then
      timeout_secs = 0
    end
  else
    timeout_secs = 0
  end
  local run, err = maki.run.spawn(ctx, {
    kind = "agent",
    description = input.description,
    prompt = input.prompt,
    subagent_type = subagent_type,
    model_tier = input.model_tier,
    thinking = thinking,
    output_schema = output_schema,
    one_shot = true,
    notify = background and "wake" or "never",
    timeout_secs = timeout_secs,
    -- The blocking path owns the sub-agent: when the user cancels the turn
    -- the run is stopped with it, so it leaves no slot behind for the next
    -- sub-agent. A background task must outlive the turn, so it is not
    -- bound.
    bind_to_caller = not background,
  })
  if err then
    return { llm_output = "sub-agent error: " .. err, is_error = true }
  end
  if background then
    -- The hub wakes the parent with the result, so the turn can end here.
    return { llm_output = "started " .. run.handle .. " (" .. run.state .. ")", format = "markdown" }
  end
  local view
  while true do
    local views, wait_err = maki.run.wait(ctx, { ids = { run.handle }, timeout_secs = 600 })
    if wait_err then
      -- The task was cancelled (Esc): the native run would otherwise go on.
      -- Best effort: the run may already be gone, and the handler can be
      -- abandoned before this cleanup runs, so the answer is dropped on
      -- purpose.
      _ = maki.run.stop(ctx, { ids = { run.handle }, wait_secs = 0 })
      return { llm_output = "sub-agent error: " .. wait_err, is_error = true }
    end
    view = views[1]
    if view.settled then
      break
    end
  end
  local text = view.summary or ""
  if view.done and view.reason ~= "completed" then
    local detail = view.detail and (": " .. view.detail) or ""
    if text ~= "" then
      return {
        llm_output = "sub-agent interrupted (" .. view.reason .. detail .. "). Partial output:\n" .. text,
        is_error = true,
      }
    end
    return { llm_output = "sub-agent error: " .. view.reason .. detail, is_error = true }
  end
  if output_schema then
    if view.structured == nil then
      return { llm_output = Runner.errors.structured_missing, is_error = true }
    end
    return { llm_output = maki.json.encode(view.structured), format = "markdown" }
  end
  if text == "" then
    return { llm_output = Runner.errors.summary_missing, is_error = true }
  end
  return { llm_output = text, format = "markdown" }
end

local function handler(input, ctx)
  local sid = ctx:session_id()
  local previous
  if input.resume then
    previous = failed[sid] and failed[sid][input.resume]
    if not previous or previous.owner ~= ctx:task_id() then
      return { llm_output = NO_CHECKPOINT:format(input.resume), is_error = true }
    end
    for key in pairs(input) do
      if key ~= "resume" and key ~= "prompt" and key ~= "background" and key ~= "description" then
        return {
          llm_output = "A resumed task only accepts resume, prompt, background and description.",
          is_error = true,
        }
      end
    end
  elseif not input.description or not input.prompt then
    return { llm_output = "A new task requires description and prompt.", is_error = true }
  end
  -- The native run has no field for an exact model spec, so a call that names
  -- one keeps the session path. A resumed task keeps the session path too: its
  -- checkpoint is a Lua session, which a native run cannot pick up.
  if not previous and maki.run.enabled(ctx) and not (Runner.allow_model and input.model) then
    return delegate(input, ctx, input.subagent_type or "research")
  end
  local task_input = previous and previous.input or input
  local prepared, prepare_err = Runner.prepare(task_input, ctx)
  if prepare_err then
    return { llm_output = prepare_err, is_error = true }
  end

  -- Scratch, so the host never picks this empty card as the row's body when it
  -- looks for one on its own.
  local card = maki.ui.buf({ scratch = true })

  -- Opened before the slot wait, so a moved task waiting for a slot can
  -- already take messages: they ride with its first prompt.
  if previous then
    prepared.options.checkpoint = previous.checkpoint
    prepared.message = (input.prompt and input.prompt ~= "") and input.prompt or CONTINUE
    if prepared.capture then
      prepared.capture.value = previous.value
    end
  end
  local sess, sess_err = maki.agent.session(ctx, prepared.options)
  if sess_err then
    return { llm_output = prepared.error_context .. sess_err, is_error = true }
  end
  if previous then
    if not failed[sid] or failed[sid][input.resume] ~= previous then
      sess:close()
      return { llm_output = NO_CHECKPOINT:format(input.resume), is_error = true }
    end
    failed[sid][input.resume] = nil
  end
  local function receipt()
    local note = Runner.allow_background and STEER_NOTE or ""
    return string.format(MOVED_RECEIPT, prepared.options.name) .. note
  end

  -- pcall so a raised error cannot leak the permit or the session: left to
  -- the garbage collector it keeps the subagent's event relay alive on an
  -- idle VM.
  local foreground_note, permit
  local run_in_background = Runner.allow_background and input.background == true
  local ok, out = pcall(function()
    -- A background task moves before it waits for a slot, so a full house
    -- never holds the model's turn. Once moved it still queues for a slot
    -- like any other task. A blocking task only gets its hook once it holds a
    -- slot. Moving fails where background work is off (a zero
    -- --background-timeout), and then the task simply runs blocking.
    if run_in_background then
      ctx:on_background(receipt)
      local moved, move_err = ctx:background()
      if not moved then
        foreground_note = string.format(FOREGROUND_NOTE, tostring(move_err))
      end
    end

    -- Shown only while every slot is taken, moved subagents included.
    permit = Runner.acquire_slot(function()
      card:set_lines(WAIT_FRAME, { head = #WAIT_FRAME })
      ctx:live_buf(card)
    end)
    card:set_lines({})

    if not run_in_background then
      ctx:on_background(receipt)
    end
    if Runner.live then
      ctx:live_buf(card)
    end
    return Runner.run(sess, prepared, card)
  end)

  if ok and out.is_error and sid and not ctx:cancelled() then
    local checkpoint = sess:checkpoint()
    if checkpoint then
      local id = sess:id()
      failed[sid] = failed[sid] or {}
      failed[sid][id] = {
        owner = ctx:task_id(),
        checkpoint = checkpoint,
        input = task_input,
        value = prepared.capture and prepared.capture.value,
      }
      out.llm_output = out.llm_output .. RESUME_HINT:format(id)
    end
  end
  sess:close(ok and out or { llm_output = tostring(out), is_error = true })
  if permit then
    permit:release()
  end
  if not ok then
    error(out, 0)
  end
  -- A good run hands the row back empty, so it needs a body. A failed one
  -- keeps its card, and the host writes the error under it, so a body would
  -- show that error twice.
  if not out.is_error then
    out.body = result_body(out.llm_output, out.is_error, ctx)
  end
  if foreground_note then
    out.llm_output = foreground_note .. "\n\n" .. out.llm_output
  end
  return out
end

local function header(input)
  return input.description or input.resume
end

local function restore(_input, output, is_error, ctx)
  return result_body(output, is_error, ctx)
end

maki.api.register_tool({
  name = "task",
  description = description,
  kind = "execute",
  audiences = { "main", "workflow" },
  examples = examples,
  schema = Runner.schema,
  handler = handler,
  header = header,
  restore = restore,
})
