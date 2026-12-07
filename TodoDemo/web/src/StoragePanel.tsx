import { Errored, For, Loading, Show, createMemo, createSignal, refresh } from "solid-js";
import { api } from "./api";

// What the replicated state holds in storage, read on request (NodeStorageReport on the server).
export function StoragePanel() {
  const [open, setOpen] = createSignal(false);
  return (
    <details class="storage" onToggle={event => setOpen(event.currentTarget.open)}>
      <summary>Replicated storage</summary>
      <Show when={open()}>
        <Errored
          fallback={(error, reset) => (
            <p class="problem">
              {String(error())} <button onClick={reset}>Try again</button>
            </p>
          )}
        >
          <Loading fallback={<p>Reading storage…</p>}>
            <Report />
          </Loading>
        </Errored>
      </Show>
    </details>
  );
}

function Report() {
  const report = createMemo(() => api.storage());
  return (
    <>
      <p>
        {report().kind} at <code>{report().location}</code>, read by <strong>{report().node}</strong> at{" "}
        {new Date(report().readAt).toLocaleTimeString()}{" "}
        <button type="button" onClick={() => refresh(report)}>
          Refresh
        </button>
      </p>
      <h3>
        Database <code>{report().database.prefix}</code>
      </h3>
      <Show when={report().database.error}>{error => <p class="problem">{error()}</p>}</Show>
      <table>
        <thead>
          <tr>
            <th>File</th>
            <th>Type</th>
            <th class="number">Size</th>
            <th>State</th>
          </tr>
        </thead>
        <tbody>
          <For each={report().database.files} fallback={<tr><td colspan={4}>Nothing published yet.</td></tr>}>
            {file => (
              <tr>
                <td>
                  <code>{file.key}</code>
                </td>
                <td>{file.type}</td>
                <td class="number">{size(file.length)}</td>
                <td>{file.deleteAfter ? "to be deleted" : file.sealed ? "sealed" : "written"}</td>
              </tr>
            )}
          </For>
        </tbody>
      </table>
      <h3>
        EventLog <code>{report().eventLog.prefix}</code>
      </h3>
      <Show when={report().eventLog.error}>{error => <p class="problem">{error()}</p>}</Show>
      <table>
        <thead>
          <tr>
            <th>Object</th>
            <th>Topic</th>
            <th class="number">Size</th>
          </tr>
        </thead>
        <tbody>
          <For each={report().eventLog.objects} fallback={<tr><td colspan={3}>No objects yet.</td></tr>}>
            {object => (
              <tr>
                <td>
                  <code>{object.key}</code>
                </td>
                <td>
                  {object.topic}
                  {object.level > 0 ? ` (merged, level ${object.level})` : ""}
                </td>
                <td class="number">{size(object.length)}</td>
              </tr>
            )}
          </For>
          <tr>
            <td>
              <code>{report().eventLog.metadataKey}</code>
            </td>
            <td>event types</td>
            <td class="number">{report().eventLog.metadataLength === null ? "—" : size(report().eventLog.metadataLength!)}</td>
          </tr>
        </tbody>
      </table>
    </>
  );
}

function size(bytes: number) {
  if (bytes < 0) return "?";
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KiB`;
  return `${(bytes / 1024 / 1024).toFixed(1)} MiB`;
}
