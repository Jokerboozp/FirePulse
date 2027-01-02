(function () {
  "use strict";

  function readLiveToken() {
    try {
      return window.localStorage.getItem("iot_token") || "";
    } catch (_) {
      return "";
    }
  }

  function syncRedAuthToken() {
    var token = readLiveToken();
    var path = window.location.pathname.slice(0, -1);
    var suffix = path.replace(/\//g, "-");
    try {
      if (token) {
        window.localStorage.setItem("auth-tokens" + suffix, JSON.stringify({ access_token: token }));
      } else {
        window.localStorage.removeItem("auth-tokens" + suffix);
      }
      if (!window.localStorage.getItem("editor-language")) {
        window.localStorage.setItem("editor-language", "zh-CN");
      }
    } catch (_) {}
    return token;
  }

  $.ajaxPrefilter(function (options, originalOptions, jqXHR) {
    var url = options.url || "";
    // 将 Node-RED 核心国际化 JSON 请求直接映射到本地静态语言包（零服务端开销、完整简体中文支持）。
    var localeMatch = /\/api\/v1\/rule-flows\/nodered\/locales\/([a-zA-Z0-9_-]+)(?:\?lng=([a-zA-Z0-9_-]+))?/.exec(url);
    if (localeMatch) {
      var ns = localeMatch[1];
      var lng = (localeMatch[2] || "zh-CN").toLowerCase().indexOf("zh") === 0 ? "zh-CN" : "en-US";
      if (ns === "editor" || ns === "infotips" || ns === "jsonata") {
        options.url = "/nodered/locales/" + lng + "/" + ns + ".json";
        return;
      }
    }
    // 为同源 /api/ 请求统一注入最新平台 JWT，支持令牌无感刷新。
    if (/^(https?:\/\/[^/]+)?\/api\//.test(url) || !/^\s*(https?:|\/|\.)/.test(url)) {
      var token = readLiveToken();
      if (token) {
        jqXHR.setRequestHeader("Authorization", "Bearer " + token);
      }
    }
  });

  function ensureInitialWorkspace() {
    if (typeof RED === "undefined" || !RED.workspaces) return;
    if (RED.workspaces.count() === 0) {
      var id = RED.nodes.id();
      var ws = {
        id: id,
        type: "tab",
        label: "新建数据清洗流转",
        disabled: false,
        info: ""
      };
      RED.nodes.addWorkspace(ws);
      RED.workspaces.show(id);
      RED.nodes.dirty(false);
      RED.view.redraw(true);
    }
  }

  function remapTemplateNodes(rawNodes) {
    if (!Array.isArray(rawNodes) || !rawNodes.length) return [];
    var idMap = {};
    rawNodes.forEach(function (item) {
      if (item && item.id) {
        idMap[item.id] = RED.nodes.id();
      }
    });
    return rawNodes.map(function (orig) {
      var item = JSON.parse(JSON.stringify(orig));
      if (item.id && idMap[item.id]) item.id = idMap[item.id];
      if (item.z && idMap[item.z]) item.z = idMap[item.z];
      if (item.g && idMap[item.g]) item.g = idMap[item.g];
      if (item.alarmNodeId && idMap[item.alarmNodeId]) item.alarmNodeId = idMap[item.alarmNodeId];
      if (Array.isArray(item.wires)) {
        item.wires = item.wires.map(function (port) {
          return Array.isArray(port)
            ? port.map(function (t) { return idMap[t] || t; })
            : [];
        });
      }
      return item;
    });
  }

  function reloadFlowsFromServer(focusFlowId) {
    $.ajax({
      headers: { Accept: "application/json" },
      cache: false,
      url: "flows",
      success: function (res) {
        if (!res) return;
        RED.nodes.clear();
        RED.nodes.version(res.rev);
        RED.nodes.import(res.flows || []);
        ensureInitialWorkspace();
        RED.nodes.dirty(false);
        RED.view.redraw(true);
        if (focusFlowId) {
          RED.workspaces.show(focusFlowId, true);
        }
        notifyParent({ type: "firepulse:ready", dirty: false, activeWorkspace: RED.workspaces.active() });
      }
    });
  }

  function notifyParent(payload) {
    if (window.parent && window.parent !== window) {
      window.parent.postMessage(payload, window.location.origin);
    }
  }

  window.addEventListener("message", function (ev) {
    if (ev.origin !== window.location.origin || !ev.data || typeof ev.data !== "object") return;
    var msg = ev.data;
    if (msg.type === "firepulse:sync-token") {
      syncRedAuthToken();
      return;
    }
    if (typeof RED === "undefined" || !RED.nodes) return;

    if (msg.type === "firepulse:import-template" && Array.isArray(msg.nodes)) {
      try {
        // 若当前仅有一个空白未修改的初始标签页，先移除空白页使导入界面更干净。
        if (!RED.nodes.dirty() && RED.workspaces.count() === 1) {
          var onlyWsId = RED.workspaces.active();
          var hasAnyNode = false;
          RED.nodes.eachNode(function (n) { if (n.z === onlyWsId) hasAnyNode = true; });
          if (!hasAnyNode && onlyWsId) {
            RED.workspaces.remove(RED.nodes.workspace(onlyWsId));
          }
        }
        var fresh = remapTemplateNodes(msg.nodes);
        RED.nodes.import(fresh);
        var tab = fresh.find(function (x) { return x.type === "tab"; });
        if (tab && tab.id) {
          RED.workspaces.show(tab.id, true);
        }
        RED.nodes.dirty(true);
        RED.view.redraw(true);
        RED.notify("已导入数据流模板「" + (msg.title || (tab && tab.label) || "数据流") + "」，调整目标 Topic 或清洗规则后点击右上角「部署生效」即可保存。", {
          type: "success",
          timeout: 4200
        });
      } catch (err) {
        RED.notify("导入场景模板失败：" + (err && err.message ? err.message : String(err)), { type: "error" });
      }
      return;
    }

    if (msg.type === "firepulse:reload-flows") {
      reloadFlowsFromServer(msg.focusFlowId || "");
      return;
    }

    if (msg.type === "firepulse:dry-run") {
      var activeTab = RED.workspaces.active();
      var triggerId = msg.nodeId || "";
      if (!triggerId) {
        RED.nodes.eachNode(function (n) {
          if (!triggerId && n.z === activeTab && String(n.type || "").indexOf("trigger.") === 0) {
            triggerId = n.id;
          }
        });
      }
      if (!triggerId) {
        RED.notify("当前工作区未找到输入节点，请先从左侧拖入一个「数据源输入」节点", { type: "warning" });
        return;
      }
      $.ajax({
        url: "inject/" + encodeURIComponent(triggerId),
        method: "POST",
        contentType: "application/json",
        data: JSON.stringify({
          flowId: activeTab,
          flows: RED.nodes.createCompleteNodeSet(),
          deviceId: msg.deviceId || "",
          event: msg.event || "",
          message: msg.message || {}
        }),
        success: function (res) {
          var list = (res && res.traces) || [];
          if (typeof window.applyFirePulseTraces === "function") {
            window.applyFirePulseTraces(RED, list);
          }
          var count = list.length;
          RED.notify("模拟报文试运行完成：共执行 " + count + " 步", { type: "success", timeout: 3000 });
          notifyParent({ type: "firepulse:dry-run-result", traces: list });
        },
        error: function (xhr) {
          var detail = (xhr.responseJSON && (xhr.responseJSON.detail || xhr.responseJSON.message)) || "试运行失败";
          RED.notify(detail, { type: "error", timeout: 4500 });
        }
      });
    }
  });

  $(function () {
    syncRedAuthToken();
    var apiBase = window.location.origin + "/api/v1/rule-flows/nodered/";
    RED.init({
      apiRootUrl: apiBase
    });

    // 监听工作区加载完成与脏状态变化，通知外层 Vue 工作台保护未部署改动。
    var booted = false;
    var checkTimer = setInterval(function () {
      if (RED.workspaces && RED.events && !booted) {
        if ($("#red-ui-loading-progress").is(":hidden")) {
          booted = true;
          clearInterval(checkTimer);
          ensureInitialWorkspace();
          RED.events.on("nodes:change", function (state) {
            notifyParent({ type: "firepulse:dirty", dirty: !!(state && state.dirty) });
          });
          RED.events.on("workspace:change", function (ev) {
            notifyParent({ type: "firepulse:workspace", activeWorkspace: ev && ev.workspace });
          });
          notifyParent({ type: "firepulse:ready", dirty: false, activeWorkspace: RED.workspaces.active() });
        }
      }
    }, 250);
  });
})();
