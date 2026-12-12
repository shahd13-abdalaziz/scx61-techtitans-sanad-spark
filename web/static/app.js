/* SANAD dashboard - tabs, run control, live log stream, speedup chart. */
(function () {
  "use strict";

  /* ------------------------------------------------------------------ tabs */
  var tabs = Array.prototype.slice.call(document.querySelectorAll(".tab"));
  tabs.forEach(function (tab) {
    tab.addEventListener("click", function () {
      tabs.forEach(function (other) {
        other.classList.toggle("is-active", other === tab);
      });
      document.querySelectorAll(".panel").forEach(function (panel) {
        panel.classList.toggle("is-active", panel.id === "panel-" + tab.dataset.tab);
      });
    });
  });

  /* ----------------------------------------------------------------- chart */
  var SVGNS = "http://www.w3.org/2000/svg";

  function el(name, attrs, text) {
    var node = document.createElementNS(SVGNS, name);
    Object.keys(attrs || {}).forEach(function (key) {
      node.setAttribute(key, attrs[key]);
    });
    if (text !== undefined) {
      node.textContent = text;
    }
    return node;
  }

  function drawChart() {
    var svg = document.getElementById("speedup-chart");
    if (!svg) return;
    var series = window.__CHART__ || [];
    svg.innerHTML = "";

    var W = 620, H = 260;
    var pad = { l: 40, r: 14, t: 16, b: 40 };
    var plotW = W - pad.l - pad.r;
    var plotH = H - pad.t - pad.b;

    if (!series.length) {
      svg.appendChild(el("text", {
        x: W / 2, y: H / 2, "text-anchor": "middle",
        fill: "#78828f", "font-size": "13"
      }, "No measurements yet"));
      return;
    }

    var maxSpeedup = 0;
    series.forEach(function (group) {
      group.points.forEach(function (point) {
        if (point.speedup > maxSpeedup) maxSpeedup = point.speedup;
      });
    });
    var yMax = Math.max(2, Math.ceil(maxSpeedup * 1.15));
    var step = yMax <= 4 ? 1 : Math.ceil(yMax / 4);

    function y(v) { return pad.t + plotH - (v / yMax) * plotH; }
    function x(i) { return pad.l + (plotW / series.length) * (i + 0.5); }

    // horizontal grid + y labels
    for (var value = 0; value <= yMax; value += step) {
      var yy = y(value);
      svg.appendChild(el("line", {
        x1: pad.l, x2: pad.l + plotW, y1: yy, y2: yy,
        stroke: value === 0 ? "#c9d0d9" : "#eef1f5", "stroke-width": 1
      }));
      svg.appendChild(el("text", {
        x: pad.l - 8, y: yy + 4, "text-anchor": "end",
        fill: "#78828f", "font-size": "11"
      }, value + "x"));
    }

    // ideal 2x reference
    if (yMax >= 2) {
      svg.appendChild(el("line", {
        x1: pad.l, x2: pad.l + plotW, y1: y(2), y2: y(2),
        stroke: "#98a2b0", "stroke-width": 1.5, "stroke-dasharray": "5 4"
      }));
      svg.appendChild(el("text", {
        x: pad.l + plotW, y: y(2) - 6, "text-anchor": "end",
        fill: "#78828f", "font-size": "10.5"
      }, "ideal 2x"));
    }

    var colors = { "1": "#9aa7b6", "2": "#d9480f" };
    var fallback = ["#d9480f", "#9aa7b6", "#8a6d3b", "#4a5563"];

    series.forEach(function (group, gi) {
      var points = group.points;
      var slot = plotW / series.length;
      var barW = Math.min(46, (slot * 0.62) / Math.max(points.length, 1));
      var startX = x(gi) - (barW * points.length) / 2;

      points.forEach(function (point, pi) {
        var height = plotH - (y(point.speedup) - pad.t);
        var bx = startX + pi * barW;
        var fill = colors[String(point.workers)] || fallback[pi % fallback.length];
        svg.appendChild(el("rect", {
          x: bx, y: y(point.speedup), width: barW - 3, height: Math.max(height, 1),
          rx: 3, fill: fill, opacity: 0.92
        }));
        svg.appendChild(el("text", {
          x: bx + (barW - 3) / 2, y: y(point.speedup) - 6,
          "text-anchor": "middle", fill: "#14181f", "font-size": "10.5",
          "font-weight": "600"
        }, point.speedup.toFixed(2) + "x"));
      });

      svg.appendChild(el("text", {
        x: x(gi), y: H - pad.b + 18, "text-anchor": "middle",
        fill: "#4a5563", "font-size": "11.5"
      }, (Math.round(group.data_pct * 100) / 100) + "% data"));
    });

    svg.appendChild(el("line", {
      x1: pad.l, x2: pad.l + plotW, y1: y(0), y2: y(0),
      stroke: "#c9d0d9", "stroke-width": 1
    }));
  }

  drawChart();

  /* ------------------------------------------------------------- run panel */
  var consoleEl = document.getElementById("console");
  var pill = document.getElementById("status-pill");
  var meta = document.getElementById("job-meta");
  var stopBtn = document.getElementById("stop-btn");
  var clearBtn = document.getElementById("clear-btn");
  var runButtons = Array.prototype.slice.call(document.querySelectorAll("button.run"));

  var currentJob = null;
  var currentKey = null;
  var source = null;
  var startedAt = null;
  var timer = null;

  function setBusy(busy) {
    runButtons.forEach(function (button) { button.disabled = busy; });
    stopBtn.disabled = !busy;
  }

  var STATUS_LABELS = {
    idle: "idle", running: "running", done: "done", failed: "failed",
    stopped: "stopped", timeout: "timed out", warning: "needs setup"
  };

  function setStatus(state, text) {
    if (pill) {
      pill.dataset.state = state;
      pill.textContent = text || STATUS_LABELS[state] || state;
    }
  }

  function clearConsole() {
    consoleEl.innerHTML = "";
  }

  function appendLine(line) {
    var span = document.createElement("span");
    span.className = "ln";
    if (line.indexOf("$ ") === 0) span.className = "ln cmd";
    else if (/^\[(error|failed|timeout)\]/i.test(line)) span.className = "ln err";
    else if (/^\[(done|ok)\]/i.test(line)) span.className = "ln ok";
    span.textContent = line === "" ? "\u00a0" : line;
    consoleEl.appendChild(span);
    consoleEl.scrollTop = consoleEl.scrollHeight;
  }

  function tickMeta() {
    if (!startedAt) return;
    var seconds = Math.max(0, Math.round((Date.now() / 1000) - startedAt));
    var mm = Math.floor(seconds / 60);
    var ss = seconds % 60;
    meta.textContent = (currentJob ? currentJob : "job") + " \u00b7 " +
      mm + ":" + (ss < 10 ? "0" + ss : ss);
  }

  function attach(job) {
    currentJob = job.id;
    currentKey = job.key;
    startedAt = job.started_at;
    setStatus("running", "running");
    setBusy(true);
    meta.textContent = job.id;
    if (timer) clearInterval(timer);
    timer = setInterval(tickMeta, 1000);
    tickMeta();

    if (source) source.close();
    source = new EventSource("/api/stream/" + job.id);
    source.onmessage = function (event) {
      appendLine(event.data);
    };
    source.addEventListener("end", function (event) {
      finish(event.data);
    });
    source.onerror = function () {
      // A finished job closes the stream; if it is really gone, ask the server.
      if (!currentJob) return;
      fetch("/api/job/" + currentJob)
        .then(function (response) { return response.ok ? response.json() : null; })
        .then(function (data) {
          if (data && data.status !== "running") finish(data.status);
        })
        .catch(function () { /* keep the log as it is */ });
    };
  }

  function finish(state) {
    if (source) { source.close(); source = null; }
    if (timer) { clearInterval(timer); timer = null; }
    setStatus(state || "done");
    setBusy(false);
    var label = currentJob ? currentJob : "run";
    meta.textContent = label + " \u00b7 finished";
    if (["bench", "partitions", "fault"].indexOf(currentKey) !== -1) {
      appendLine("[note] this run writes a results file - open the Results tab and refresh to see it.");
    }
    currentJob = null;
    currentKey = null;
    startedAt = null;
  }

  runButtons.forEach(function (button) {
    button.addEventListener("click", function () {
      if (button.disabled) return;
      var target = button.dataset.target;
      var payload = { target: target };
      if (target === "bench") {
        payload.data_dir = document.getElementById("opt-data-dir").value;
        payload.workers = document.getElementById("opt-workers").value;
        payload.runs = document.getElementById("opt-runs").value;
      }
      setBusy(true);
      setStatus("running", "starting");
      clearConsole();
      appendLine("$ starting " + target + " ...");

      fetch("/api/run", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload)
      })
        .then(function (response) {
          return response.json().then(function (body) {
            return { ok: response.ok, body: body };
          });
        })
        .then(function (result) {
          if (!result.ok) {
            appendLine("[error] " + (result.body.error || "could not start the run"));
            setStatus("failed", "failed");
            setBusy(false);
            return;
          }
          clearConsole();
          attach(result.body.job);
        })
        .catch(function (error) {
          appendLine("[error] " + error);
          setStatus("failed", "failed");
          setBusy(false);
        });
    });
  });

  stopBtn.addEventListener("click", function () {
    if (!currentJob) return;
    appendLine("[stop] asking the run to stop ...");
    fetch("/api/stop", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ job_id: currentJob })
    }).catch(function () { /* the stream will report the end */ });
  });

  clearBtn.addEventListener("click", function () {
    if (currentJob) return;
    consoleEl.innerHTML = "";
  });

  /* Reconnect to a run that was already going when the page loaded. */
  if (window.__CURRENT__ && window.__CURRENT__.id) {
    document.querySelector('.tab[data-tab="run"]').click();
    appendLine("$ reconnecting to " + window.__CURRENT__.argv.join(" "));
    attach(window.__CURRENT__);
  }
})();
