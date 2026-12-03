const statusEl = document.getElementById("status");
const table = document.getElementById("employees");
const tbody = table.querySelector("tbody");

function showStatus(text, isError = false) {
  statusEl.textContent = text;
  statusEl.className = isError ? "error" : "muted";
  statusEl.hidden = false;
}

function cell(text, className) {
  const td = document.createElement("td");
  td.textContent = text; // textContent, nu innerHTML: datele nu pot injecta HTML
  if (className) td.className = className;
  return td;
}

async function loadEmployees() {
  table.hidden = true;

  if (!window.API_URL) {
    showStatus("Gateway-ul din cloud nu e conectat încă (se configurează la deploy-ul în Azure).");
    return;
  }

  showStatus("Se încarcă…");
  try {
    const res = await fetch(`${window.API_URL}/employees`, { headers: { Accept: "application/json" } });
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const employees = await res.json();

    tbody.replaceChildren(...employees.map(e => {
      const tr = document.createElement("tr");
      tr.append(
        cell(e.name), cell(e.position), cell(e.department),
        cell(Number(e.salary).toLocaleString("ro-RO"), "num"));
      return tr;
    }));

    if (employees.length === 0) {
      showStatus("Nu există angajați.");
    } else {
      statusEl.hidden = true;
      table.hidden = false;
    }
  } catch (err) {
    showStatus(`Nu am putut contacta gateway-ul: ${err.message}`, true);
  }
}

document.getElementById("reload").addEventListener("click", loadEmployees);
loadEmployees();
