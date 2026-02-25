<script>
  import { onDestroy } from "svelte";

  const apiBaseUrl = (import.meta.env.VITE_API_BASE_URL || "http://localhost:8080").replace(/\/$/, "");

  let selectedFile = null;
  let dataPointsInput = "Invoice Number\nTotal Amount\nDue Date";
  let isSubmitting = false;

  let documentId = "";
  let status = "";
  let requestedAt = "";
  let completedAt = "";
  let extractedData = {};
  let apiError = "";

  let pollTimer = null;

  $: extractedEntries = Object.entries(extractedData || {});

  function onFileChange(event) {
    const [file] = event.target.files || [];
    selectedFile = file || null;
  }

  function parseDataPoints() {
    return [...new Set(dataPointsInput.split(/\n|,/g).map((value) => value.trim()).filter(Boolean))];
  }

  async function submitDocument() {
    apiError = "";

    if (!selectedFile) {
      apiError = "Please select a PDF file before submitting.";
      return;
    }

    const dataPoints = parseDataPoints();
    if (dataPoints.length === 0) {
      apiError = "Please provide at least one data point.";
      return;
    }

    isSubmitting = true;

    try {
      const formData = new FormData();
      formData.append("file", selectedFile);
      formData.append("data_points", JSON.stringify(dataPoints));

      const response = await fetch(`${apiBaseUrl}/api/documents`, {
        method: "POST",
        body: formData,
      });

      if (!response.ok) {
        const errorText = await response.text();
        throw new Error(errorText || `upload failed with status ${response.status}`);
      }

      const payload = await response.json();
      documentId = payload.document_id;
      status = payload.status || "PENDING";
      extractedData = {};
      requestedAt = "";
      completedAt = "";

      await fetchDocumentResult();
      startPolling();
    } catch (error) {
      apiError = error instanceof Error ? error.message : String(error);
    } finally {
      isSubmitting = false;
    }
  }

  async function fetchDocumentResult() {
    if (!documentId) {
      return;
    }

    const response = await fetch(`${apiBaseUrl}/api/documents/${documentId}`);
    if (!response.ok) {
      const errorText = await response.text();
      throw new Error(errorText || `status lookup failed with ${response.status}`);
    }

    const payload = await response.json();
    status = String(payload.status || "").toUpperCase();
    extractedData = payload.extracted_data || {};
    requestedAt = payload.requested_at || "";
    completedAt = payload.completed_at || "";
    apiError = payload.error || "";

    if (status === "COMPLETED" || status === "FAILED") {
      stopPolling();
    }
  }

  function startPolling() {
    stopPolling();
    pollTimer = setInterval(async () => {
      try {
        await fetchDocumentResult();
      } catch (error) {
        apiError = error instanceof Error ? error.message : String(error);
        stopPolling();
      }
    }, 2000);
  }

  function stopPolling() {
    if (pollTimer) {
      clearInterval(pollTimer);
      pollTimer = null;
    }
  }

  function statusClass(currentStatus) {
    const upper = String(currentStatus || "").toUpperCase();
    if (upper === "COMPLETED") return "completed";
    if (upper === "FAILED") return "failed";
    return "pending";
  }

  onDestroy(() => {
    stopPolling();
  });
</script>

<main>
  <h1>PDF Data Point Extraction</h1>
  <p class="muted">Upload a PDF, specify target data points, and review extracted values.</p>

  <section class="card">
    <div class="field">
      <label for="pdf-file">PDF document</label>
      <input id="pdf-file" type="file" accept="application/pdf" on:change={onFileChange} />
    </div>

    <div class="field">
      <label for="data-points">Data points (one per line or comma-separated)</label>
      <textarea
        id="data-points"
        bind:value={dataPointsInput}
        placeholder="Invoice Number&#10;Total Amount&#10;Due Date"
      ></textarea>
    </div>

    <button on:click={submitDocument} disabled={isSubmitting}>
      {#if isSubmitting}
        Submitting...
      {:else}
        Submit for Extraction
      {/if}
    </button>
  </section>

  {#if apiError}
    <section class="card">
      <p class="error">{apiError}</p>
    </section>
  {/if}

  {#if documentId}
    <section class="card">
      <h2>Extraction Job</h2>
      <p><strong>Document ID:</strong> {documentId}</p>
      <p>
        <strong>Status:</strong>
        <span class={`status-pill ${statusClass(status)}`}>{status || "PENDING"}</span>
      </p>
      {#if requestedAt}
        <p><strong>Requested at:</strong> {requestedAt}</p>
      {/if}
      {#if completedAt}
        <p><strong>Completed at:</strong> {completedAt}</p>
      {/if}
    </section>
  {/if}

  {#if extractedEntries.length > 0}
    <section class="card">
      <h2>Extracted Data Points</h2>
      <table>
        <thead>
          <tr>
            <th>Data Point</th>
            <th>Extracted Value</th>
          </tr>
        </thead>
        <tbody>
          {#each extractedEntries as [dataPoint, value]}
            <tr>
              <td>{dataPoint}</td>
              <td>{value}</td>
            </tr>
          {/each}
        </tbody>
      </table>
    </section>
  {/if}
</main>
