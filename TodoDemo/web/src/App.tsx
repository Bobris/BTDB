import {
  Errored,
  For,
  Loading,
  Show,
  action,
  createMemo,
  createOptimisticStore,
  createSignal,
  onFlush,
  onSettled,
  refresh
} from "solid-js";
import { api, type Todo } from "./api";
import { StoragePanel } from "./StoragePanel";

type Filter = "all" | "active" | "done";

export function App() {
  return (
    <main class="app">
      <Errored
        fallback={(error, reset) => (
          <div class="problem">
            Cannot reach the server: {String(error())} <button onClick={reset}>Try again</button>
          </div>
        )}
      >
        <Loading fallback={<p class="connecting">Connecting to the cluster…</p>}>
          <Todos />
        </Loading>
      </Errored>
      <StoragePanel />
      <p class="about">
        Every change is an event in the BTDB EventLog. Each node of the cluster consumes it into its own replicated
        database, so open this page on two nodes and watch them agree. <em>Clear completed</em> runs as a backend action
        on whichever node the leader picks, and every done todo goes away by itself a day later, through a delayed one.
      </p>
    </main>
  );
}

let temporaryIds = 0;

function Todos() {
  // The server's list, with optimistic writes shown on top while their requests run.
  const [todos, setTodos] = createOptimisticStore<Todo[]>(() => api.list(), [], { key: "id" });
  const node = createMemo(() => api.node());
  const [filter, setFilter] = createSignal<Filter>("all");
  const [problem, setProblem] = createSignal<string | null>(null);
  // The last cleanup's time when "Clear completed" was clicked; a newer cleanup ends the wait.
  const [clearSince, setClearSince] = createSignal<string | null>(null);

  const remaining = createMemo(() => todos.filter(todo => !todo.done).length);
  const completed = createMemo(() => todos.length - remaining());
  const visible = createMemo(() => {
    const shown = filter();
    return todos.filter(todo => shown === "all" || (shown === "done") === todo.done);
  });
  const clearing = createMemo(() => clearSince() !== null && (node().lastCleanup?.at ?? "") === clearSince());

  // Any node's change reaches this node's database and then this page.
  onSettled(() => {
    const events = new EventSource("/api/events");
    events.addEventListener("changed", () => {
      refresh(todos);
      refresh(node);
    });
    const roles = setInterval(() => refresh(node), 3000);
    return () => {
      events.close();
      clearInterval(roles);
    };
  });

  const add = action(function* (title: string) {
    setTodos(list => {
      list.push({ id: -++temporaryIds, title, done: false, createdAt: new Date().toISOString(), removeAt: null });
    });
    yield api.add(title);
    refresh(todos);
  });

  const toggle = action(function* (id: number, done: boolean) {
    setTodos(list => {
      const todo = list.find(one => one.id === id);
      if (todo) {
        todo.done = done;
        todo.removeAt = null; // the server schedules the removal
      }
    });
    yield api.change(id, { done });
    refresh(todos);
  });

  const toggleAll = action(function* (done: boolean) {
    const changing = todos.filter(todo => todo.done !== done && todo.id > 0).map(todo => todo.id);
    setTodos(list => {
      for (const todo of list) {
        if (todo.done !== done) todo.removeAt = null;
        todo.done = done;
      }
    });
    yield Promise.all(changing.map(id => api.change(id, { done })));
    refresh(todos);
  });

  const rename = action(function* (id: number, title: string) {
    setTodos(list => {
      const todo = list.find(one => one.id === id);
      if (todo) todo.title = title;
    });
    yield api.change(id, { title });
    refresh(todos);
  });

  const remove = action(function* (id: number) {
    setTodos(list => list.filter(todo => todo.id !== id));
    yield api.remove(id);
    refresh(todos);
  });

  const report = (work: Promise<unknown>) => {
    setProblem(null);
    work.catch((error: Error) => setProblem(error.message));
  };

  return (
    <section class="todos">
      <header>
        <h1>todos</h1>
        <p class="node">
          served by <strong>{node().node}</strong>{" "}
          <span class={["role", node().role.toLowerCase()]}>{node().role}</span>{" "}
          <span class="storage-kind" title={node().storageLocation}>
            {node().storageKind}
          </span>
        </p>
      </header>

      <form
        class="new"
        onSubmit={event => {
          event.preventDefault();
          // Uncontrolled: a signal written here would join the action's transition and stay held until it settles.
          const input = event.currentTarget.elements.namedItem("title") as HTMLInputElement;
          const title = input.value.trim();
          if (!title) return;
          input.value = "";
          report(add(title));
        }}
      >
        <input
          type="checkbox"
          class="toggle-all"
          title="Mark all as done"
          checked={todos.length > 0 && remaining() === 0}
          disabled={todos.length === 0}
          onChange={event => report(toggleAll(event.currentTarget.checked))}
        />
        <input class="title" name="title" placeholder="What needs to be done?" maxlength={200} autocomplete="off" autofocus />
      </form>

      <Show when={problem()}>{message => <p class="problem">{message()}</p>}</Show>

      <ul class="list">
        <For each={visible()} fallback={<li class="empty">{todos.length === 0 ? "Nothing to do." : "Nothing here."}</li>}>
          {todo => (
            <TodoItem
              todo={todo}
              onToggle={done => report(toggle(todo.id, done))}
              onRename={title => report(rename(todo.id, title))}
              onRemove={() => report(remove(todo.id))}
            />
          )}
        </For>
      </ul>

      <footer class="bar">
        <span class="count">
          {remaining()} {remaining() === 1 ? "item" : "items"} left
        </span>
        <nav class="filters">
          <For each={["all", "active", "done"] as Filter[]}>
            {name => (
              <button type="button" class={{ selected: filter() === name }} onClick={() => setFilter(name)}>
                {name}
              </button>
            )}
          </For>
        </nav>
        <button
          type="button"
          class="clear"
          disabled={completed() === 0 || clearing()}
          onClick={() => {
            setClearSince(node().lastCleanup?.at ?? "");
            report(api.clearCompleted());
          }}
        >
          {clearing() ? "Clearing…" : `Clear completed (${completed()})`}
        </button>
      </footer>

      <Show when={node().lastCleanup}>
        {cleanup => (
          <p class="cleanup">
            Last cleanup ran on <strong>{cleanup().node}</strong> and removed {cleanup().removed}{" "}
            {cleanup().removed === 1 ? "todo" : "todos"} at {new Date(cleanup().at).toLocaleTimeString()}.
          </p>
        )}
      </Show>
    </section>
  );
}

function TodoItem(props: {
  todo: Todo;
  onToggle: (done: boolean) => void;
  onRename: (title: string) => void;
  onRemove: () => void;
}) {
  const [editing, setEditing] = createSignal(false);
  const [text, setText] = createSignal("");
  let open = false; // one commit per edit, whether by Enter or by leaving the field

  const start = () => {
    open = true;
    setText(props.todo.title);
    setEditing(true);
  };
  const finish = (save: boolean) => {
    if (!open) return;
    open = false;
    onFlush(() => setEditing(false)); // closes now, not when the rename's action settles
    const title = text().trim();
    if (!save || title === props.todo.title) return;
    if (title) props.onRename(title);
    else props.onRemove();
  };

  return (
    <li class={["todo", { done: props.todo.done, saving: props.todo.id < 0 }]}>
      <Show
        when={editing()}
        fallback={
          <>
            <input
              type="checkbox"
              class="toggle"
              checked={props.todo.done}
              disabled={props.todo.id < 0}
              onChange={event => props.onToggle(event.currentTarget.checked)}
            />
            <label onDblClick={() => props.todo.id > 0 && start()}>{props.todo.title}</label>
            <Show when={props.todo.done && props.todo.removeAt}>
              {at => (
                <span class="removal" title="Done todos go away by themselves">
                  goes {removalTime(at())}
                </span>
              )}
            </Show>
            <button type="button" class="remove" title="Remove" disabled={props.todo.id < 0} onClick={() => props.onRemove()}>
              ×
            </button>
          </>
        }
      >
        <EditField value={text()} onInput={setText} onFinish={finish} />
      </Show>
    </li>
  );
}

/** "at 14:05:09" today, "Thu 14:05" later. */
function removalTime(at: string) {
  const when = new Date(at);
  return when.toDateString() === new Date().toDateString()
    ? `at ${when.toLocaleTimeString()}`
    : when.toLocaleString([], { weekday: "short", hour: "2-digit", minute: "2-digit" });
}

function EditField(props: { value: string; onInput: (text: string) => void; onFinish: (save: boolean) => void }) {
  let input: HTMLInputElement | undefined;
  // Runs once the field is on the page; a ref runs before it is attached.
  onSettled(() => {
    input?.focus();
    input?.select();
  });
  return (
    <input
      class="edit"
      maxlength={200}
      value={props.value}
      ref={element => (input = element)}
      onInput={event => props.onInput(event.currentTarget.value)}
      onKeyDown={event => {
        if (event.key === "Enter") props.onFinish(true);
        else if (event.key === "Escape") props.onFinish(false);
      }}
      onBlur={() => props.onFinish(true)}
    />
  );
}
