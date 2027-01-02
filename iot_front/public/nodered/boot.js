(function () {
  "use strict";

  function readLiveToken() {
    try {
      return window.localStorage.getItem("iot_token") || "";
    } catch (_) {
      return "";
    }
  }

  function rewriteLocaleUrl(url) {
    if (typeof url !== "string") return url;
    var localeMatch = /\/api\/v1\/rule-flows\/nodered\/locales\/([a-zA-Z0-9_-]+)(?:\?lng=([a-zA-Z0-9_-]+))?/.exec(url);
    if (!localeMatch) return url;
    var ns = localeMatch[1];
    var rawLng = (localeMatch[2] || "zh-CN").toLowerCase();
    var lng = rawLng.indexOf("en") === 0 ? "en-US" : "zh-CN";
    if (ns === "editor" || ns === "infotips" || ns === "jsonata" || ns === "node-red") {
      return "/nodered/locales/" + lng + "/" + ns + ".json?v=20270102c";
    }
    return url;
  }

  // i18nextHttpBackend 直接使用 XMLHttpRequest / fetch 而非 jQuery $.ajax，统一拦截确保简体中文包 100% 命中。
  if (typeof window.XMLHttpRequest !== "undefined") {
    var origOpen = window.XMLHttpRequest.prototype.open;
    window.XMLHttpRequest.prototype.open = function (method, url) {
      var args = Array.prototype.slice.call(arguments);
      args[1] = rewriteLocaleUrl(url);
      return origOpen.apply(this, args);
    };
  }
  if (typeof window.fetch === "function") {
    var origFetch = window.fetch;
    window.fetch = function (input, init) {
      if (typeof input === "string") {
        input = rewriteLocaleUrl(input);
      }
      return origFetch.call(this, input, init);
    };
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
      // 默认强制采用简体中文界面（修复此前浏览器曾缓存 en-US 或 zh 导致界面残留英文的问题）。
      if (window.localStorage.getItem("fp_editor_lang_init") !== "zh-CN") {
        window.localStorage.setItem("editor-language", "zh-CN");
        window.localStorage.setItem("fp_editor_lang_init", "zh-CN");
      }
      // 清除可能被鼠标中键误隐藏的标签页记录，避免标签页隐藏后无法直观找回。
      window.localStorage.removeItem("hiddenTabs");
    } catch (_) {}
    return token;
  }

  $.ajaxPrefilter(function (options, originalOptions, jqXHR) {
    var url = options.url || "";
    var rewritten = rewriteLocaleUrl(url);
    if (rewritten !== url) {
      options.url = rewritten;
      return;
    }
    // 为同源 /api/ 请求统一注入最新平台 JWT，支持令牌无感刷新。
    if (/^(https?:\/\/[^/]+)?\/api\//.test(url) || !/^\s*(https?:|\/|\.)/.test(url)) {
      var token = readLiveToken();
      if (token) {
        jqXHR.setRequestHeader("Authorization", "Bearer " + token);
      }
    }
  });

  function createBlankWorkspace() {
    var id = RED.nodes.id();
    var ws = {
      id: id,
      type: "tab",
      label: "新建数据清洗流转",
      disabled: false,
      info: ""
    };
    RED.nodes.addWorkspace(ws);
    RED.workspaces.add(ws);
    RED.workspaces.show(id);
    return ws;
  }

  function ensureInitialWorkspace() {
    if (typeof RED === "undefined" || !RED.workspaces) return;
    if (RED.workspaces.count() === 0) {
      createBlankWorkspace();
      RED.nodes.dirty(false);
      RED.view.redraw(true);
    }
  }

  function performDeleteWorkspace(ws) {
    if (!ws || ws.locked) {
      if (ws && ws.locked) {
        RED.notify("该数据流标签页已锁定，请先右键解锁后再关闭删除", { type: "warning", timeout: 3000 });
      }
      return;
    }
    var prevDirty = RED.nodes.dirty();
    // Node-RED 原生限制最后一个标签页不允许删除；先补一个空白工作区再移除目标标签页，支持关闭任意标签页。
    if (RED.workspaces.count() <= 1) {
      createBlankWorkspace();
    }
    var wsOrder = RED.nodes.getWorkspaceOrder();
    ws._index = wsOrder.indexOf(ws.id);
    RED.workspaces.remove(ws);
    var historyEvent = RED.nodes.removeWorkspace(ws.id);
    historyEvent.t = "delete";
    historyEvent.dirty = prevDirty;
    historyEvent.workspaces = [ws];
    RED.history.push(historyEvent);
    RED.nodes.dirty(true);
    if (RED.sidebar && RED.sidebar.config) {
      RED.sidebar.config.refresh();
    }
    RED.view.redraw(true);
    RED.notify("已关闭标签页「" + (ws.label || ws.id) + "」，点击右上角「部署生效」即可同步保存（Ctrl+Z 可撤销）", {
      type: "success",
      timeout: 3600
    });
  }

  function requestCloseWorkspaceTab(tabId) {
    if (!tabId || typeof RED === "undefined" || !RED.nodes) return;
    var subflow = RED.nodes.subflow && RED.nodes.subflow(tabId);
    if (subflow) {
      RED.workspaces.remove(subflow);
      return;
    }
    var ws = RED.nodes.workspace(tabId);
    if (!ws) return;
    if (ws.locked) {
      RED.notify("该数据流标签页已锁定，请先右键解锁后再关闭删除", { type: "warning", timeout: 3000 });
      return;
    }
    var childNodes = RED.nodes.filterNodes({ z: ws.id }) || [];
    // 新建且尚未拖入任何节点的空白草稿页支持直接一键关闭。
    if (ws.added && childNodes.length === 0 && RED.workspaces.count() > 1) {
      performDeleteWorkspace(ws);
      return;
    }
    var dialog = RED.notify(
      "<p>确定要关闭并删除数据流标签页 <b>" +
        $("<div>").text(ws.label || ws.id).html() +
        "</b> 吗？</p><p style='margin-top:6px;font-size:12px;color:#64748b;'>删除后点击右上角「部署生效」即会从服务端移除（部署前可按 Ctrl+Z 撤销）。</p>",
      {
        modal: true,
        fixed: true,
        type: "warning",
        buttons: [
          {
            text: "取消",
            click: function () {
              dialog.close();
            }
          },
          {
            text: "关闭并删除",
            class: "primary",
            click: function () {
              dialog.close();
              performDeleteWorkspace(ws);
            }
          }
        ]
      }
    );
  }

  function mountWorkspaceTabCloseButtons() {
    var ul = document.getElementById("red-ui-workspace-tabs");
    if (!ul) return;

    function decorateTabs() {
      var items = ul.querySelectorAll("li.red-ui-tab");
      for (var i = 0; i < items.length; i++) {
        var li = items[i];
        if (li.querySelector(".fp-tab-close-btn")) continue;
        var link = li.querySelector("a.red-ui-tab-label");
        if (!link) continue;
        var href = link.getAttribute("href") || "";
        var tabId = href.charAt(0) === "#" ? href.slice(1) : "";
        if (!tabId) continue;

        var btn = document.createElement("button");
        btn.type = "button";
        btn.className = "fp-tab-close-btn";
        btn.title = "关闭并删除此数据流";
        btn.setAttribute("aria-label", "关闭并删除此数据流");
        btn.textContent = "×";
        (function (targetId) {
          btn.addEventListener("mousedown", function (e) {
            e.stopPropagation();
          });
          btn.addEventListener("dblclick", function (e) {
            e.preventDefault();
            e.stopPropagation();
          });
          btn.addEventListener("click", function (e) {
            e.preventDefault();
            e.stopPropagation();
            requestCloseWorkspaceTab(targetId);
          });
        })(tabId);
        li.appendChild(btn);
      }
    }

    decorateTabs();
    var observer = new MutationObserver(function () {
      decorateTabs();
    });
    observer.observe(ul, { childList: true, subtree: false });

    // 同时增强双击抽屉内的原生「删除」按钮，使其在仅剩 1 个标签页时也能正常删除。
    if (RED.workspaces && typeof RED.workspaces.delete === "function" && !RED.workspaces._fpPatchedDelete) {
      var origDelete = RED.workspaces.delete;
      RED.workspaces.delete = function (ws) {
        var target = ws || RED.nodes.workspace(RED.workspaces.active());
        if (target && RED.workspaces.count() <= 1) {
          performDeleteWorkspace(target);
          return;
        }
        return origDelete.apply(this, arguments);
      };
      RED.workspaces._fpPatchedDelete = true;
    }
  }

  function scrollWorkspaceIntoView(tabId) {
    if (typeof RED === "undefined" || !RED.nodes) return;
    var wsId = tabId || (RED.workspaces && RED.workspaces.active());
    if (!wsId) return;
    var chart = $("#red-ui-workspace-chart");
    if (!chart.length) return;
    var nodes = RED.nodes.filterNodes({ z: wsId }) || [];
    if (!nodes.length) {
      chart.scrollLeft(0);
      chart.scrollTop(0);
      return;
    }
    var minX = Infinity;
    var minY = Infinity;
    for (var i = 0; i < nodes.length; i++) {
      if (typeof nodes[i].x === "number" && nodes[i].x < minX) minX = nodes[i].x;
      if (typeof nodes[i].y === "number" && nodes[i].y < minY) minY = nodes[i].y;
    }
    chart.scrollLeft(isFinite(minX) ? Math.max(0, minX - 200) : 0);
    chart.scrollTop(isFinite(minY) ? Math.max(0, minY - 140) : 0);
  }

  function remapTemplateNodes(rawNodes) {
    if (!Array.isArray(rawNodes) || !rawNodes.length) return [];
    var idMap = {};
    var shiftX = 0;
    var shiftY = 0;
    rawNodes.forEach(function (item) {
      if (item && item.id) {
        idMap[item.id] = RED.nodes.id();
      }
      if (item && item.type && item.type !== "tab" && item.type !== "subflow") {
        var x = Number(item.x || 0);
        var y = Number(item.y || 0);
        var safeX = String(item.type).indexOf("trigger.") === 0 ? 190 : 145;
        if (safeX - x > shiftX) shiftX = safeX - x;
        if (100 - y > shiftY) shiftY = 100 - y;
      }
    });
    return rawNodes.map(function (orig) {
      var item = JSON.parse(JSON.stringify(orig));
      if (item.id && idMap[item.id]) item.id = idMap[item.id];
      if (item.z && idMap[item.z]) item.z = idMap[item.z];
      if (item.g && idMap[item.g]) item.g = idMap[item.g];
      if (item.alarmNodeId && idMap[item.alarmNodeId]) item.alarmNodeId = idMap[item.alarmNodeId];
      if (item.type && item.type !== "tab" && item.type !== "subflow") {
        item.x = Number(item.x || 200) + shiftX;
        item.y = Number(item.y || 150) + shiftY;
      }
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
        setTimeout(function () {
          scrollWorkspaceIntoView(focusFlowId || RED.workspaces.active());
        }, 40);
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
            var emptyWs = RED.nodes.workspace(onlyWsId);
            if (emptyWs) {
              RED.workspaces.remove(emptyWs);
              RED.nodes.removeWorkspace(onlyWsId);
            }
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
        setTimeout(function () {
          scrollWorkspaceIntoView(tab && tab.id);
        }, 40);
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

    // 监听工作区加载完成与脏状态变化，挂载标签页关闭按钮并通知外层 Vue 工作台保护未部署改动。
    var booted = false;
    var checkTimer = setInterval(function () {
      if (RED.workspaces && RED.events && !booted) {
        if ($("#red-ui-loading-progress").is(":hidden")) {
          booted = true;
          clearInterval(checkTimer);
          ensureInitialWorkspace();
          mountWorkspaceTabCloseButtons();
          setTimeout(function () {
            scrollWorkspaceIntoView(RED.workspaces.active());
          }, 40);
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
