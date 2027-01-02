(function () {
  "use strict";

  var FIRE_CATEGORIES = [
    { value: "", label: "全部消防品类" },
    { value: "smoke_detector", label: "独立式感烟探测器 (smoke_detector)" },
    { value: "heat_detector", label: "感温火灾探测器 (heat_detector)" },
    { value: "gas_detector", label: "可燃气体探测器 (gas_detector)" },
    { value: "electrical_fire", label: "电气火灾监控探测器 (electrical_fire)" },
    { value: "water_pressure", label: "消防管网水压传感器 (water_pressure)" },
    { value: "liquid_level", label: "消防水池/水箱液位计 (liquid_level)" },
    { value: "fire_hydrant", label: "智能室外消火栓 (fire_hydrant)" },
    { value: "manual_call_point", label: "手动火灾报警按钮 (manual_call_point)" },
    { value: "audible_visual_alarm", label: "声光警报器 (audible_visual_alarm)" },
    { value: "fire_panel", label: "火灾报警控制器/主机 (fire_panel)" },
    { value: "fire_door", label: "防火门监控器 (fire_door)" },
    { value: "sprinkler", label: "自动喷淋末端试水装置 (sprinkler)" }
  ];

  var COMMON_TELEMETRY_CHIPS = [
    { field: "smoke_density", label: "烟雾浓度 smoke_density", sample: "smoke_density >= 0.35" },
    { field: "temperature", label: "温度 temperature(℃)", sample: "temperature >= 58" },
    { field: "pressure", label: "管网水压 pressure(kPa)", sample: "pressure < 150" },
    { field: "liquid_level", label: "液位 liquid_level(m)", sample: "liquid_level < 1.2" },
    { field: "residual_current", label: "剩余电流 residual_current(mA)", sample: "residual_current >= 500" },
    { field: "cable_temp", label: "线缆温度 cable_temp(℃)", sample: "cable_temp >= 70" },
    { field: "gas_lel", label: "可燃气体 gas_lel(%LEL)", sample: "gas_lel >= 20" },
    { field: "battery", label: "电池电量 battery(%)", sample: "battery < 20" }
  ];

  var TEMPLATE_VAR_CHIPS = [
    { token: "{{deviceName}}", label: "设备名称" },
    { token: "{{deviceId}}", label: "设备编号" },
    { token: "{{floorPath}}", label: "单位/建筑/楼层位置" },
    { token: "{{temperature}}", label: "温度值" },
    { token: "{{smoke_density}}", label: "烟雾浓度" },
    { token: "{{pressure}}", label: "水压值" },
    { token: "{{battery}}", label: "电量值" }
  ];

  var catalog = {
    loaded: false,
    loading: null,
    products: [],
    devices: [],
    units: []
  };

  function getToken() {
    try {
      return window.localStorage.getItem("iot_token") || "";
    } catch (_) {
      return "";
    }
  }

  function fetchPlatformCatalog(force) {
    if (catalog.loaded && !force) {
      return $.Deferred().resolve(catalog).promise();
    }
    if (catalog.loading && !force) {
      return catalog.loading;
    }
    var headers = { Accept: "application/json" };
    var token = getToken();
    if (token) {
      headers.Authorization = "Bearer " + token;
    }
    var pReq = $.ajax({ url: "/api/v1/products?page=1&pageSize=200", headers: headers, cache: false }).then(
      function (res) { return (res && res.items) || (Array.isArray(res) ? res : []); },
      function () { return []; }
    );
    var dReq = $.ajax({ url: "/api/v1/device-registry?page=1&pageSize=500", headers: headers, cache: false }).then(
      function (res) { return (res && res.items) || (Array.isArray(res) ? res : []); },
      function () { return []; }
    );
    var sReq = $.ajax({ url: "/api/v1/sites", headers: headers, cache: false }).then(
      function (res) { return (res && res.units) || (res && res.items) || (Array.isArray(res) ? res : []); },
      function () { return []; }
    );
    catalog.loading = $.when(pReq, dReq, sReq).then(function (products, devices, units) {
      catalog.products = products || [];
      catalog.devices = devices || [];
      catalog.units = units || [];
      catalog.loaded = true;
      catalog.loading = null;
      return catalog;
    });
    return catalog.loading;
  }

  function escapeHtml(str) {
    return String(str == null ? "" : str)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function populateSelect($sel, options, currentVal, emptyLabel) {
    $sel.empty();
    if (emptyLabel !== null && emptyLabel !== undefined) {
      $sel.append($("<option>", { value: "", text: emptyLabel }));
    }
    var seen = {};
    if (emptyLabel !== null && emptyLabel !== undefined) {
      seen[""] = true;
    }
    (options || []).forEach(function (opt) {
      if (!opt || seen[opt.value]) return;
      seen[opt.value] = true;
      $sel.append($("<option>", { value: opt.value, text: opt.label }));
    });
    if (currentVal && !seen[currentVal]) {
      $sel.append($("<option>", { value: currentVal, text: currentVal + " (当前配置)" }));
    }
    $sel.val(currentVal || "");
  }

  function bindScopeSelectors(node) {
    var $prod = $("#node-input-productId");
    var $cat = $("#node-input-deviceCategory");
    var $unit = $("#node-input-unitId");
    var $bldg = $("#node-input-buildingId");
    var $floor = $("#node-input-floorId");

    if ($cat.length && $cat.is("select")) {
      populateSelect($cat, FIRE_CATEGORIES.slice(1), node.deviceCategory || "", "全部消防品类");
    }

    fetchPlatformCatalog(false).then(function (cat) {
      if ($prod.length && $prod.is("select")) {
        var prodOpts = cat.products.map(function (p) {
          var suffix = p.category ? " · " + p.category : "";
          return { value: p.id, label: (p.name || p.id) + " (" + p.id + suffix + ")" };
        });
        populateSelect($prod, prodOpts, node.productId || "", "全部产品模板");
      }

      if ($unit.length && $unit.is("select")) {
        var unitOpts = cat.units.map(function (u) {
          return { value: u.id, label: u.name || u.id };
        });
        populateSelect($unit, unitOpts, node.unitId || "", "全部联网单位");

        var refreshBuildings = function (keepBldg, keepFloor) {
          var uid = $unit.val() || "";
          var bldgs = [];
          cat.units.forEach(function (u) {
            if (!uid || u.id === uid) {
              (u.buildings || []).forEach(function (b) {
                bldgs.push({ value: b.id, label: (uid ? "" : (u.name || u.id) + " / ") + (b.name || b.id), raw: b });
              });
            }
          });
          populateSelect($bldg, bldgs, keepBldg || "", "全部建筑楼栋");
          refreshFloors(keepFloor);
        };

        var refreshFloors = function (keepFloor) {
          var uid = $unit.val() || "";
          var bid = $bldg.val() || "";
          var floors = [];
          cat.units.forEach(function (u) {
            if (uid && u.id !== uid) return;
            (u.buildings || []).forEach(function (b) {
              if (bid && b.id !== bid) return;
              (b.floors || []).forEach(function (fl) {
                var prefix = bid ? "" : (b.name || b.id) + " / ";
                floors.push({ value: fl.id, label: prefix + (fl.name || fl.id) });
              });
            });
          });
          populateSelect($floor, floors, keepFloor || "", "全部楼层区域");
        };

        $unit.off("change.fp").on("change.fp", function () { refreshBuildings("", ""); });
        $bldg.off("change.fp").on("change.fp", function () { refreshFloors(""); });
        refreshBuildings(node.buildingId || "", node.floorId || "");
      }
    });
  }

  function collectProductChips(node) {
    var chips = [];
    var seen = {};
    catalog.products.forEach(function (p) {
      var tm = p.thingModel || {};
      (tm.properties || []).forEach(function (prop) {
        var id = prop.identifier || prop.id || prop.field;
        if (!id || seen[id]) return;
        seen[id] = true;
        var unit = prop.unit ? "(" + prop.unit + ")" : "";
        var sample = id + " > " + (prop.alarmHigh != null ? prop.alarmHigh : 50);
        chips.push({ field: id, label: (prop.name || id) + " " + id + unit, sample: sample });
      });
    });
    COMMON_TELEMETRY_CHIPS.forEach(function (c) {
      if (!seen[c.field]) {
        seen[c.field] = true;
        chips.push(c);
      }
    });
    return chips.slice(0, 12);
  }

  function renderExpressionChips($container, $input, mode) {
    if (!$container.length || !$input.length) return;
    fetchPlatformCatalog(false).then(function () {
      $container.empty();
      var list = mode === "template" ? TEMPLATE_VAR_CHIPS : collectProductChips();
      list.forEach(function (item) {
        var text = mode === "template" ? item.label + " " + item.token : item.label;
        var $chip = $("<span>", { class: "fp-chip", text: text });
        $chip.on("click", function () {
          var cur = $input.val() || "";
          if (mode === "template") {
            $input.val(cur + item.token).trigger("change").trigger("focus");
          } else if (mode === "propertyOnly") {
            $input.val(item.field).trigger("change").trigger("focus");
          } else if (mode === "multiline") {
            $input.val(cur ? cur.replace(/\s+$/, "") + "\n" + item.sample : item.sample).trigger("change").trigger("focus");
          } else {
            $input.val(cur ? cur + " && " + item.sample : item.sample).trigger("change").trigger("focus");
          }
        });
        $container.append($chip);
      });
    });
  }

  function applyFirePulseTraces(RED, traces) {
    if (!RED || !RED.nodes || !Array.isArray(traces)) return;
    traces.forEach(function (tr) {
      if (!tr || !tr.nodeId) return;
      var target = RED.nodes.node(tr.nodeId);
      if (!target) {
        RED.nodes.eachNode(function (n) {
          if (!target && String(n.id || "").replace(/\./g, "_") === tr.nodeId) {
            target = n;
          }
        });
      }
      if (!target) return;
      var fill = "green";
      var shape = "dot";
      var text = "→ " + (tr.port || "未命中") + " · " + (tr.micros || 0) + "μs";
      if (tr.error) {
        fill = "red";
        shape = "ring";
        text = tr.error;
      } else if (!tr.port || tr.port === "false" || tr.port === "unmatched") {
        fill = "grey";
        shape = "ring";
      } else if (tr.port === "LOOP_ABORTED") {
        fill = "yellow";
        shape = "ring";
        text = "循环熔断";
      }
      if (text.length > 36) text = text.slice(0, 36) + "…";
      target.status = { text: text, fill: fill, shape: shape };
      target.dirtyStatus = true;
      if (RED.view && typeof RED.view.redrawStatus === "function") {
        RED.view.redrawStatus(target);
      }
    });
  }
  window.applyFirePulseTraces = applyFirePulseTraces;

  function triggerDryRunFromButton(RED, node) {
    var allNodes = RED.nodes.createCompleteNodeSet();
    RED.notify("正在试运行触发器「" + escapeHtml(node.name || node.type) + "」…", { type: "compact", timeout: 1800 });
    $.ajax({
      url: "inject/" + encodeURIComponent(node.id),
      method: "POST",
      contentType: "application/json",
      data: JSON.stringify({
        flowId: node.z,
        flows: allNodes
      }),
      success: function (res) {
        var list = (res && res.traces) || [];
        applyFirePulseTraces(RED, list);
        var count = list.length;
        RED.notify("试运行完成：共经过 " + count + " 个节点（画布状态角标与右侧调试栏已同步更新）", {
          type: "success",
          timeout: 3200
        });
      },
      error: function (xhr) {
        var msg = (xhr.responseJSON && (xhr.responseJSON.detail || xhr.responseJSON.message)) || xhr.statusText || "试运行失败";
        RED.notify("试运行未通过：" + escapeHtml(msg), { type: "error", timeout: 5000 });
      }
    });
  }

  var SCOPE_FILTER_HTML =
    '<div class="fp-form-section">' +
      '<div class="fp-form-section-title"><span>设备与空间范围过滤（留空匹配全部）</span></div>' +
      '<div class="form-row"><label for="node-input-productId"><i class="fa fa-cube"></i> 产品模板</label><select id="node-input-productId"></select></div>' +
      '<div class="form-row"><label for="node-input-deviceCategory"><i class="fa fa-fire-extinguisher"></i> 消防品类</label><select id="node-input-deviceCategory"></select></div>' +
      '<div class="form-row"><label for="node-input-unitId"><i class="fa fa-sitemap"></i> 联网单位</label><select id="node-input-unitId"></select></div>' +
      '<div class="form-row"><label for="node-input-buildingId"><i class="fa fa-building-o"></i> 建筑楼栋</label><select id="node-input-buildingId"></select></div>' +
      '<div class="form-row"><label for="node-input-floorId"><i class="fa fa-bars"></i> 所属楼层</label><select id="node-input-floorId"></select></div>' +
      '<div class="form-row"><label for="node-input-deviceIds"><i class="fa fa-hdd-o"></i> 指定设备</label><input type="text" id="node-input-deviceIds" placeholder="可选：多个设备编号用英文逗号分隔" /></div>' +
    '</div>';

  var TEMPLATES = {
    "trigger.telemetry":
      '<div class="fp-editor-dialog">' +
        '<div class="fp-form-section">' +
          '<div class="fp-form-section-title"><span>基础信息</span><span class="fp-badge-stage1">Stage-1 实时触发</span></div>' +
          '<div class="form-row"><label for="node-input-name"><i class="fa fa-tag"></i> 节点名称</label><input type="text" id="node-input-name" placeholder="例如：烟感遥测上报" /></div>' +
          '<p class="fp-form-hint">当匹配范围内的消防设备上报属性遥测或报警报文时立即触发下游链路。点击节点左侧方钮可一键注入模拟报文试运行。</p>' +
        '</div>' +
        SCOPE_FILTER_HTML +
      '</div>',

    "trigger.device_state":
      '<div class="fp-editor-dialog">' +
        '<div class="fp-form-section">' +
          '<div class="fp-form-section-title"><span>在线状态事件</span><span class="fp-badge-stage1">Stage-1 状态触发</span></div>' +
          '<div class="form-row"><label for="node-input-name"><i class="fa fa-tag"></i> 节点名称</label><input type="text" id="node-input-name" placeholder="例如：重点消防主机离线" /></div>' +
          '<div class="form-row"><label for="node-input-event"><i class="fa fa-exchange"></i> 监听状态</label>' +
            '<select id="node-input-event">' +
              '<option value="">任意状态变更 (ONLINE / OFFLINE / ALARM)</option>' +
              '<option value="OFFLINE">通信离线 (OFFLINE)</option>' +
              '<option value="ONLINE">恢复上线 (ONLINE)</option>' +
              '<option value="ALARM">进入报警态 (ALARM)</option>' +
              '<option value="NORMAL">恢复正常态 (NORMAL)</option>' +
            '</select>' +
          '</div>' +
        '</div>' +
        SCOPE_FILTER_HTML +
      '</div>',

    "trigger.alarm_event":
      '<div class="fp-editor-dialog">' +
        '<div class="fp-form-section">' +
          '<div class="fp-form-section-title"><span>告警生命周期触发</span><span class="fp-badge-stage1">Stage-1 告警联动</span></div>' +
          '<div class="form-row"><label for="node-input-name"><i class="fa fa-tag"></i> 节点名称</label><input type="text" id="node-input-name" placeholder="例如：3分钟超时未接警" /></div>' +
          '<div class="form-row"><label for="node-input-event"><i class="fa fa-bell-o"></i> 告警事件</label>' +
            '<select id="node-input-event">' +
              '<option value="ACTIVE">新告警触发 (ACTIVE)</option>' +
              '<option value="UNACKED_TIMEOUT">超时未接警升级 (UNACKED_TIMEOUT)</option>' +
              '<option value="ACKED">人工已接警确认 (ACKED)</option>' +
              '<option value="VERIFIED">现场已核实登记 (VERIFIED)</option>' +
              '<option value="RECOVERED">告警已自动/手动恢复 (RECOVERED)</option>' +
            '</select>' +
          '</div>' +
          '<div class="form-row" id="fp-row-timeout"><label for="node-input-timeoutMinutes"><i class="fa fa-hourglass-o"></i> 超时时间(分)</label><input type="number" id="node-input-timeoutMinutes" min="1" max="1440" placeholder="例如：3（超过 3 分钟未接警自动触发）" /></div>' +
          '<p class="fp-form-hint">下游可直接判断 <code>alarmType == "FIRE"</code>、<code>alarmLevel == "CRITICAL"</code>、<code>triggerCount >= 3</code> 等内置告警上下文字段。</p>' +
        '</div>' +
        SCOPE_FILTER_HTML +
      '</div>',

    "trigger.cron":
      '<div class="fp-editor-dialog">' +
        '<div class="fp-form-section">' +
          '<div class="fp-form-section-title"><span>定时巡查调度（北京时间）</span><span class="fp-badge-stage1">自动注入最新遥测快照</span></div>' +
          '<div class="form-row"><label for="node-input-name"><i class="fa fa-tag"></i> 节点名称</label><input type="text" id="node-input-name" placeholder="例如：每日晨间无线烟感电量巡查" /></div>' +
          '<div class="form-row"><label for="node-input-cron"><i class="fa fa-calendar"></i> Cron 表达式</label><input type="text" id="node-input-cron" placeholder="分 时 日 月 周，例如：30 8 * * *" /></div>' +
          '<div class="fp-chip-bar" id="fp-cron-presets"></div>' +
          '<p class="fp-form-hint">支持按产品、消防品类、楼层动态筛选目标设备（无需死写设备 ID），触发时自动读取每台设备的最新遥测属性供下游过滤节点判断。</p>' +
        '</div>' +
        SCOPE_FILTER_HTML +
      '</div>',

    "logic.filter":
      '<div class="fp-editor-dialog">' +
        '<div class="fp-form-section">' +
          '<div class="fp-form-section-title"><span>表达式条件过滤</span><span class="fp-badge-stage1">Stage-1 微秒级判定</span></div>' +
          '<div class="form-row"><label for="node-input-name"><i class="fa fa-tag"></i> 节点名称</label><input type="text" id="node-input-name" placeholder="例如：烟雾浓度 >= 0.35" /></div>' +
          '<div class="form-row"><label for="node-input-expression"><i class="fa fa-code"></i> 过滤表达式</label><input type="text" id="node-input-expression" placeholder="例如：smoke_density >= 0.35 && temperature > 50" /></div>' +
          '<div class="fp-chip-bar" id="fp-filter-chips"></div>' +
          '<div class="form-row"><label for="node-input-activeStart"><i class="fa fa-sun-o"></i> 生效开始时间</label><input type="text" id="node-input-activeStart" placeholder="可选 HH:MM，例如 22:00（支持跨午夜时段）" /></div>' +
          '<div class="form-row"><label for="node-input-activeEnd"><i class="fa fa-moon-o"></i> 生效结束时间</label><input type="text" id="node-input-activeEnd" placeholder="可选 HH:MM，例如 06:00" /></div>' +
          '<p class="fp-form-hint">输出端口 1 为<strong>条件命中 (true)</strong>，输出端口 2 为<strong>条件未命中/不在生效时段 (false)</strong>。</p>' +
        '</div>' +
      '</div>',

    "logic.switch":
      '<div class="fp-editor-dialog">' +
        '<div class="fp-form-section">' +
          '<div class="fp-form-section-title"><span>多路条件路由（按序匹配首个命中分支）</span><span class="fp-badge-stage1">动态多输出端口</span></div>' +
          '<div class="form-row"><label for="node-input-name"><i class="fa fa-tag"></i> 节点名称</label><input type="text" id="node-input-name" placeholder="例如：水压分级路由" /></div>' +
          '<div class="form-row"><label for="node-input-casesText"><i class="fa fa-random"></i> 分支表达式</label><textarea id="node-input-casesText" rows="5" placeholder="每行一条分支条件表达式，例如：\npressure < 100\npressure < 150\npressure >= 200"></textarea></div>' +
          '<div class="fp-chip-bar" id="fp-switch-chips"></div>' +
          '<p class="fp-form-hint">保存后将自动生成 <code>N + 1</code> 个输出端口：前 N 个对应每行分支条件（<code>case_1..case_N</code>），最后一个固定为<strong>默认兜底 (default)</strong>。</p>' +
        '</div>' +
      '</div>',

    "logic.window":
      '<div class="fp-editor-dialog">' +
        '<div class="fp-form-section">' +
          '<div class="fp-form-section-title"><span>时间窗口防抖 / 累计次数 / 骤升跳变</span><span class="fp-badge-stage1">每设备独立状态窗</span></div>' +
          '<div class="form-row"><label for="node-input-name"><i class="fa fa-tag"></i> 节点名称</label><input type="text" id="node-input-name" placeholder="例如：持续 30s 水压欠压防抖" /></div>' +
          '<div class="form-row"><label for="fp-window-kind"><i class="fa fa-sliders"></i> 窗口模式</label>' +
            '<select id="fp-window-kind">' +
              '<option value="duration">持续达标防抖（连续 N 秒满足表达式才放行）</option>' +
              '<option value="count">滑动窗累计次数（W 秒内累计命中 K 次放行）</option>' +
              '<option value="delta">测点骤升/骤降跳变（W 秒内属性变化幅度 >= Δ）</option>' +
            '</select>' +
          '</div>' +
          '<div class="form-row fp-win-expr"><label for="node-input-expression"><i class="fa fa-code"></i> 判定表达式</label><input type="text" id="node-input-expression" placeholder="例如：pressure < 150（留空则每次到达均计入）" /></div>' +
          '<div class="fp-chip-bar fp-win-expr" id="fp-window-chips"></div>' +
          '<div class="form-row fp-win-dur"><label for="node-input-durationSeconds"><i class="fa fa-clock-o"></i> 持续秒数</label><input type="number" id="node-input-durationSeconds" min="1" placeholder="例如：30" /></div>' +
          '<div class="form-row fp-win-cnt"><label for="node-input-withinSeconds"><i class="fa fa-arrows-h"></i> 统计时间窗(秒)</label><input type="number" id="node-input-withinSeconds" min="1" placeholder="例如：60" /></div>' +
          '<div class="form-row fp-win-only-cnt"><label for="node-input-count"><i class="fa fa-hashtag"></i> 触发次数阈值</label><input type="number" id="node-input-count" min="1" placeholder="例如：3" /></div>' +
          '<div class="form-row fp-win-delta"><label for="node-input-property"><i class="fa fa-line-chart"></i> 监测属性名</label><input type="text" id="node-input-property" placeholder="例如：cable_temp 或 temperature" /></div>' +
          '<div class="fp-chip-bar fp-win-delta" id="fp-window-prop-chips"></div>' +
          '<div class="form-row fp-win-delta"><label for="node-input-delta"><i class="fa fa-bolt"></i> 变化幅度阈值</label><input type="number" step="any" id="node-input-delta" min="0.001" placeholder="例如：15（60秒内温升/骤降超过 15）" /></div>' +
          '<div class="form-row"><label for="node-input-cooldownSeconds"><i class="fa fa-shield"></i> 冷却抑制(秒)</label><input type="number" id="node-input-cooldownSeconds" min="0" placeholder="可选，触发后冷却期内不再重复放行，如 120" /></div>' +
        '</div>' +
      '</div>',

    "logic.spatial_check":
      '<div class="fp-editor-dialog">' +
        '<div class="fp-form-section">' +
          '<div class="fp-form-section-title"><span>同楼层 / 同建筑多探测器空间复合确认</span><span class="fp-badge-stage1">热影子空间聚合</span></div>' +
          '<div class="form-row"><label for="node-input-name"><i class="fa fa-tag"></i> 节点名称</label><input type="text" id="node-input-name" placeholder="例如：同楼层温感 >= 55℃ 复核" /></div>' +
          '<div class="form-row"><label for="node-input-scope"><i class="fa fa-building-o"></i> 空间复核范围</label>' +
            '<select id="node-input-scope">' +
              '<option value="SAME_FLOOR">同一楼层平面 (SAME_FLOOR)</option>' +
              '<option value="SAME_BUILDING">同一栋建筑 (SAME_BUILDING)</option>' +
            '</select>' +
          '</div>' +
          '<div class="form-row"><label for="node-input-condition"><i class="fa fa-code"></i> 邻近设备条件</label><input type="text" id="node-input-condition" placeholder="例如：temperature >= 55 || deviceCategory == &quot;heat_detector&quot;" /></div>' +
          '<div class="fp-chip-bar" id="fp-spatial-chips"></div>' +
          '<div class="form-row"><label for="node-input-withinSeconds"><i class="fa fa-clock-o"></i> 有效时间窗(秒)</label><input type="number" id="node-input-withinSeconds" min="1" max="3600" placeholder="默认 60 秒内活跃上报的邻近设备" /></div>' +
          '<div class="form-row"><label for="node-input-minMatchedDevices"><i class="fa fa-users"></i> 最少匹配台数</label><input type="number" id="node-input-minMatchedDevices" min="1" max="50" placeholder="默认 1 台" /></div>' +
          '<div class="form-row"><label for="node-input-excludeTriggerDevice"><i class="fa fa-ban"></i> 排除当前设备</label><input type="checkbox" id="node-input-excludeTriggerDevice" /> <span class="fp-form-hint">仅统计除当前触发设备以外的其他邻近设备（推荐勾选）</span></div>' +
          '<p class="fp-form-hint">输出端口 1 为<strong>空间复合确认命中 (matched)</strong>，输出端口 2 为<strong>单点异常未命中 (unmatched)</strong>。</p>' +
        '</div>' +
      '</div>',

    "flow.delay":
      '<div class="fp-editor-dialog">' +
        '<div class="fp-form-section">' +
          '<div class="fp-form-section-title"><span>持久化延时等待与状态复核</span><span class="fp-badge-stage2">Stage-2 持久化队列</span></div>' +
          '<div class="form-row"><label for="node-input-name"><i class="fa fa-tag"></i> 节点名称</label><input type="text" id="node-input-name" placeholder="例如：延时等待 90s" /></div>' +
          '<div class="form-row"><label for="node-input-durationSeconds"><i class="fa fa-hourglass-half"></i> 延时秒数</label><input type="number" id="node-input-durationSeconds" min="1" max="86400" placeholder="1 ~ 86400 秒" /></div>' +
          '<div class="form-row"><label for="node-input-recheck"><i class="fa fa-check-circle-o"></i> 到期复核告警</label><input type="checkbox" id="node-input-recheck" /> <span class="fp-form-hint">勾选后若关联告警在延时期间已恢复或关闭，则自动终止后续动作</span></div>' +
        '</div>' +
      '</div>',

    "flow.transform":
      '<div class="fp-editor-dialog">' +
        '<div class="fp-form-section">' +
          '<div class="fp-form-section-title"><span>上下文字段加工与模板组装</span><span class="fp-badge-stage1">自动保留数值/布尔类型</span></div>' +
          '<div class="form-row"><label for="node-input-name"><i class="fa fa-tag"></i> 节点名称</label><input type="text" id="node-input-name" placeholder="例如：组装现场火警摘要" /></div>' +
          '<div class="form-row"><label for="node-input-fieldsJson"><i class="fa fa-sliders"></i> 字段映射 JSON</label><textarea id="node-input-fieldsJson" rows="5" placeholder=\'{"summary": "{{floorPath}} {{deviceName}} 温度={{temperature}}℃", "boost": "2.5"}\'></textarea></div>' +
          '<div class="fp-chip-bar" id="fp-transform-chips"></div>' +
          '<div class="form-row"><label for="node-input-replace"><i class="fa fa-eraser"></i> 清空原有属性</label><input type="checkbox" id="node-input-replace" /> <span class="fp-form-hint">默认不勾选（保留上游全部遥测属性并合并新字段）</span></div>' +
        '</div>' +
      '</div>',

    "action.alarm":
      '<div class="fp-editor-dialog">' +
        '<div class="fp-form-section">' +
          '<div class="fp-form-section-title"><span>告警状态机动作（触发告警 / 自动恢复消警）</span><span class="fp-badge-stage1">联动平台告警中心</span></div>' +
          '<div class="form-row"><label for="node-input-name"><i class="fa fa-tag"></i> 节点名称</label><input type="text" id="node-input-name" placeholder="例如：触发紧急复合火警" /></div>' +
          '<div class="form-row"><label for="node-input-mode"><i class="fa fa-cog"></i> 动作模式</label>' +
            '<select id="node-input-mode">' +
              '<option value="TRIGGER">触发或升级活动告警 (TRIGGER)</option>' +
              '<option value="RECOVER">自动恢复指定告警节点的活动告警 (RECOVER)</option>' +
            '</select>' +
          '</div>' +
          '<div class="fp-alarm-trigger-rows">' +
            '<div class="form-row"><label for="node-input-level"><i class="fa fa-exclamation-triangle"></i> 告警等级</label>' +
              '<select id="node-input-level">' +
                '<option value="CRITICAL">紧急 (CRITICAL)</option>' +
                '<option value="HIGH">高危 (HIGH)</option>' +
                '<option value="MEDIUM">中等 (MEDIUM)</option>' +
                '<option value="LOW">低危/提示 (LOW)</option>' +
              '</select>' +
            '</div>' +
            '<div class="form-row"><label for="node-input-alarmType"><i class="fa fa-fire"></i> 告警类型</label>' +
              '<select id="node-input-alarmType">' +
                '<option value="FIRE">火警报警 (FIRE)</option>' +
                '<option value="ELECTRICAL">电气火灾 (ELECTRICAL)</option>' +
                '<option value="GAS">燃气泄漏 (GAS)</option>' +
                '<option value="WATER">消防水系统异常 (WATER)</option>' +
                '<option value="FAULT">设备故障 (FAULT)</option>' +
                '<option value="OFFLINE">通信离线 (OFFLINE)</option>' +
              '</select>' +
            '</div>' +
            '<div class="form-row"><label for="node-input-titleTemplate"><i class="fa fa-font"></i> 告警内容模板</label><input type="text" id="node-input-titleTemplate" placeholder="例如：{{floorPath}} {{deviceName}} 烟温复合确认火警" /></div>' +
            '<div class="fp-chip-bar" id="fp-alarm-chips"></div>' +
          '</div>' +
          '<div class="fp-alarm-recover-rows">' +
            '<div class="form-row"><label for="node-input-alarmNodeId"><i class="fa fa-link"></i> 目标告警节点</label><select id="node-input-alarmNodeId"></select></div>' +
            '<p class="fp-form-hint">当设备数值回归正常区间时，自动恢复所选告警节点产生的未关闭告警并重算设备业务状态。</p>' +
          '</div>' +
        '</div>' +
      '</div>',

    "action.camera":
      '<div class="fp-editor-dialog">' +
        '<div class="fp-form-section">' +
          '<div class="fp-form-section-title"><span>关联摄像头实时抓拍 / 短视频取证</span><span class="fp-badge-stage2">Stage-2 异步媒体联动</span></div>' +
          '<div class="form-row"><label for="node-input-name"><i class="fa fa-tag"></i> 节点名称</label><input type="text" id="node-input-name" placeholder="例如：联动现场摄像头录制 15s 视频" /></div>' +
          '<div class="form-row"><label for="node-input-mode"><i class="fa fa-video-camera"></i> 取证方式</label>' +
            '<select id="node-input-mode">' +
              '<option value="SNAPSHOT">抓拍高清静态画面 (SNAPSHOT)</option>' +
              '<option value="CLIP">录制 MP4 短视频存证 (CLIP)</option>' +
            '</select>' +
          '</div>' +
          '<div class="form-row" id="fp-camera-dur-row"><label for="node-input-durationSeconds"><i class="fa fa-film"></i> 录制时长(秒)</label><input type="number" id="node-input-durationSeconds" min="5" max="30" placeholder="5 ~ 30 秒，默认 15 秒" /></div>' +
          '<p class="fp-form-hint">请接在「生成告警」或「告警事件触发」节点下游，抓拍照片或 MP4 录像将自动按点位/同楼层优先级匹配摄像头并挂载到告警附件。</p>' +
        '</div>' +
      '</div>',

    "action.device_cmd":
      '<div class="fp-editor-dialog">' +
        '<div class="fp-form-section">' +
          '<div class="fp-form-section-title"><span>下发物模型设备控制指令</span><span class="fp-badge-stage2">Stage-2 可靠指令下发</span></div>' +
          '<div class="form-row"><label for="node-input-name"><i class="fa fa-tag"></i> 节点名称</label><input type="text" id="node-input-name" placeholder="例如：远程消音 / 启动声光警报" /></div>' +
          '<div class="form-row"><label for="node-input-deviceId"><i class="fa fa-bullseye"></i> 目标控制设备</label><select id="node-input-deviceId"></select></div>' +
          '<div class="form-row"><label for="fp-cmd-select"><i class="fa fa-list-alt"></i> 物模型指令</label><select id="fp-cmd-select"></select></div>' +
          '<div class="form-row"><label for="node-input-command"><i class="fa fa-terminal"></i> 指令标识符</label><input type="text" id="node-input-command" placeholder="例如：mute、reset、open_valve" /></div>' +
          '<div class="form-row"><label for="node-input-dataJson"><i class="fa fa-code"></i> 指令参数 JSON</label><textarea id="node-input-dataJson" rows="4" placeholder=\'{"duration": 60, "sourceDevice": "{{deviceId}}"}\'></textarea></div>' +
          '<p class="fp-form-hint">支持选择 <code>当前触发设备 (@trigger)</code> 或指定联动受控设备；字符串参数值支持 <code>{{...}}</code> 动态模板替换，数值结果会自动转为数值类型。输出端口 1 为下发成功，端口 2 为下发失败。</p>' +
        '</div>' +
      '</div>',

    "action.northbound":
      '<div class="fp-editor-dialog">' +
        '<div class="fp-form-section">' +
          '<div class="fp-form-section-title"><span>平台告警通知 / 云端 AI 归因 / 北向推送</span><span class="fp-badge-stage2">Stage-2 异步北向动作</span></div>' +
          '<div class="form-row"><label for="node-input-name"><i class="fa fa-tag"></i> 节点名称</label><input type="text" id="node-input-name" placeholder="例如：启动云端 AI 根因归因" /></div>' +
          '<div class="form-row"><label for="node-input-mode"><i class="fa fa-paper-plane"></i> 联动通道</label>' +
            '<select id="node-input-mode">' +
              '<option value="NOTIFY">发送平台告警通知策略 (NOTIFY)</option>' +
              '<option value="AI_DIAGNOSIS">启动云端 AI 告警原因归因 (AI_DIAGNOSIS)</option>' +
              '<option value="WEBHOOK">外部 HTTP Webhook 推送 (WEBHOOK)</option>' +
              '<option value="MQTT">MQTT 北向主题桥接 (MQTT)</option>' +
              '<option value="KAFKA">Kafka 北向流桥接 (KAFKA)</option>' +
            '</select>' +
          '</div>' +
          '<div class="form-row fp-nb-url"><label for="node-input-url"><i class="fa fa-globe"></i> 目标地址/主题</label><input type="text" id="node-input-url" placeholder="HTTPS Webhook 地址 或 MQTT/Kafka 子主题后缀" /></div>' +
          '<div class="form-row fp-nb-headers"><label for="node-input-headersJson"><i class="fa fa-key"></i> 请求头 JSON</label><textarea id="node-input-headersJson" rows="3" placeholder=\'{"X-Webhook-Token": "..."}\'></textarea></div>' +
          '<div class="form-row fp-nb-env"><label for="node-input-envelope"><i class="fa fa-envelope-o"></i> 标准信封包装</label><input type="checkbox" id="node-input-envelope" /> <span class="fp-form-hint">输出包含 tenantId/deviceId/deviceName/location/alarmId/properties 完整上下文信封</span></div>' +
        '</div>' +
      '</div>'
  };

  var HELPS = {
    "trigger.telemetry": "<p>监听消防设备通过协议包解析后的标准属性或事件报文（<code>StandardMessage</code>）。可按产品模板、消防品类、联网单位/建筑/楼层或指定设备列表过滤。</p><p>点击画布节点左侧的触发按钮可无需部署立即对当前画布执行单步 Dry-Run 试运行。</p>",
    "trigger.device_state": "<p>监听设备在线与业务状态变更（<code>OFFLINE</code> 离线、<code>ONLINE</code> 上线、<code>ALARM</code> 报警、<code>NORMAL</code> 恢复正常），常与「延时等待」组合过滤瞬时网络闪断。</p>",
    "trigger.alarm_event": "<p>监听平台告警生命周期事件，支持配置 <code>UNACKED_TIMEOUT</code>（例如超过 3 分钟无人接警自动升级催办并启动云端 AI 研判）。</p>",
    "trigger.cron": "<p>按标准 5 段 Cron（北京时间）定时扫描匹配范围内的设备，自动注入每台设备最新的遥测属性快照，适合无线烟感低电量巡查、消防水箱静默水位核查等场景。</p>",
    "logic.filter": "<p>基于高性能规则表达式过滤报文，支持配置跨午夜生效时间窗（如夜间值守模式 22:00–06:00）。端口 1 为命中（<code>true</code>），端口 2 为未命中（<code>false</code>）。</p>",
    "logic.switch": "<p>多分支路由器：从上到下依次求值每行表达式，命中首个分支即从对应端口发出；全部未命中时走末尾默认兜底端口（<code>default</code>）。</p>",
    "logic.window": "<p>每台设备独立维护滑动窗口状态：支持「连续 N 秒达标防抖」「W 秒内累计触发 K 次」「W 秒内属性值骤升/骤降 Δ」三种确定性消防防误报算法。</p>",
    "logic.spatial_check": "<p>利用同建筑/同楼层实时热影子缓存，毫秒级复核周边其他探测器是否在指定时间窗内协同异常（如烟感报警 + 同层温感升温双确认）。</p>",
    "flow.delay": "<p>进入持久化异步队列等待指定秒数，进程重启不丢失；勾选「到期复核告警」可在等待期间告警已人工关闭或恢复时自动取消后续动作。</p>",
    "flow.transform": "<p>使用 <code>{{deviceName}}</code>、<code>{{floorPath}}</code>、<code>{{temperature}}</code> 等模板组装新字段；默认无损保留上游全部原始数值/布尔属性。</p>",
    "action.alarm": "<p>调用平台核心告警状态机生成/升级活动告警，或在恢复分支中指定上游告警节点自动恢复消警并重算设备状态。停用或删除规则流时也会自动清理关联未关闭告警。</p>",
    "action.camera": "<p>按设备绑定点位与同楼层优先级匹配现场摄像头，异步抓拍高清截图或录制 5–30 秒 MP4 短视频并自动存入当前告警证据附件。</p>",
    "action.device_cmd": "<p>通过协议包编码器向 <code>@trigger</code>（当前触发设备）或指定联动设备下发物模型控制指令（如声光报警、远程消音、电磁阀联动）。</p>",
    "action.northbound": "<p>触发平台告警通知策略（<code>NOTIFY</code>）、云端 AI 告警原因归因（<code>AI_DIAGNOSIS</code>），或通过受 SSRF 保护的 Webhook / MQTT / Kafka 推送北向事件。</p>"
  };

  function commonDefaults(extra) {
    return Object.assign({
      name: { value: "" },
      productId: { value: "" },
      deviceCategory: { value: "" },
      deviceIds: { value: "" },
      unitId: { value: "" },
      buildingId: { value: "" },
      floorId: { value: "" }
    }, extra || {});
  }

  window.registerFirePulseNodes = function (RED) {
    var $cfgRoot = $("#red-ui-editor-node-configs");
    if (!$cfgRoot.length) {
      $cfgRoot = $("body");
    }
    Object.keys(TEMPLATES).forEach(function (type) {
      if (!$("script[data-template-name='" + type + "']").length) {
        $("<script>", { type: "text/html", "data-template-name": type }).html(TEMPLATES[type]).appendTo($cfgRoot);
      }
      if (HELPS[type] && !$("script[data-help-name='" + type + "']").length) {
        $("<script>", { type: "text/html", "data-help-name": type }).html(HELPS[type]).appendTo($cfgRoot);
      }
    });

    var triggerButton = {
      enabled: function () { return true; },
      onclick: function () { triggerDryRunFromButton(RED, this); }
    };

    // 1. 消防触发器
    RED.nodes.registerType("trigger.telemetry", {
      category: "消防触发器",
      color: "#fbbf24",
      defaults: commonDefaults(),
      inputs: 0,
      outputs: 1,
      icon: "font-awesome/fa-rss",
      paletteLabel: "遥测数据上报",
      label: function () { return this.name || (this.deviceCategory ? "遥测 · " + this.deviceCategory : "遥测数据上报"); },
      outputLabels: ["标准遥测报文 (out)"],
      button: triggerButton,
      oneditprepare: function () { bindScopeSelectors(this); }
    });

    RED.nodes.registerType("trigger.device_state", {
      category: "消防触发器",
      color: "#fbbf24",
      defaults: commonDefaults({ event: { value: "OFFLINE" } }),
      inputs: 0,
      outputs: 1,
      icon: "font-awesome/fa-heartbeat",
      paletteLabel: "设备在线状态",
      label: function () { return this.name || ("设备状态 · " + (this.event || "任意")); },
      outputLabels: ["状态事件 (out)"],
      button: triggerButton,
      oneditprepare: function () { bindScopeSelectors(this); }
    });

    RED.nodes.registerType("trigger.alarm_event", {
      category: "消防触发器",
      color: "#f59e0b",
      defaults: commonDefaults({
        event: { value: "ACTIVE" },
        timeoutMinutes: { value: 3 }
      }),
      inputs: 0,
      outputs: 1,
      icon: "font-awesome/fa-bell-o",
      paletteLabel: "告警生命周期",
      label: function () {
        if (this.name) return this.name;
        if (this.event === "UNACKED_TIMEOUT") return "超时未接警 (" + (this.timeoutMinutes || 3) + "m)";
        return "告警事件 · " + (this.event || "ACTIVE");
      },
      outputLabels: ["告警上下文 (out)"],
      button: triggerButton,
      oneditprepare: function () {
        bindScopeSelectors(this);
        var toggle = function () {
          $("#fp-row-timeout").toggle($("#node-input-event").val() === "UNACKED_TIMEOUT");
        };
        $("#node-input-event").on("change", toggle);
        toggle();
      }
    });

    RED.nodes.registerType("trigger.cron", {
      category: "消防触发器",
      color: "#f59e0b",
      defaults: commonDefaults({ cron: { value: "30 8 * * *" } }),
      inputs: 0,
      outputs: 1,
      icon: "font-awesome/fa-clock-o",
      paletteLabel: "定时巡查调度",
      label: function () { return this.name || ("定时 · " + (this.cron || "30 8 * * *")); },
      outputLabels: ["设备最新遥测快照 (out)"],
      button: triggerButton,
      oneditprepare: function () {
        bindScopeSelectors(this);
        var $bar = $("#fp-cron-presets").empty();
        [
          { label: "每日 08:30", val: "30 8 * * *" },
          { label: "每小时整点", val: "0 * * * *" },
          { label: "每 15 分钟", val: "*/15 * * * *" },
          { label: "每周一 09:00", val: "0 9 * * 1" }
        ].forEach(function (p) {
          $("<span>", { class: "fp-chip", text: p.label + " (" + p.val + ")" })
            .on("click", function () { $("#node-input-cron").val(p.val).trigger("change"); })
            .appendTo($bar);
        });
      }
    });

    // 2. 逻辑与空间复核
    RED.nodes.registerType("logic.filter", {
      category: "逻辑与空间复核",
      color: "#7dd3fc",
      defaults: {
        name: { value: "" },
        expression: { value: "", required: true },
        activeStart: { value: "" },
        activeEnd: { value: "" }
      },
      inputs: 1,
      outputs: 2,
      icon: "font-awesome/fa-filter",
      paletteLabel: "表达式过滤",
      label: function () { return this.name || this.expression || "表达式过滤"; },
      outputLabels: ["条件命中 (true)", "未命中 (false)"],
      oneditprepare: function () {
        renderExpressionChips($("#fp-filter-chips"), $("#node-input-expression"), "expr");
      }
    });

    RED.nodes.registerType("logic.switch", {
      category: "逻辑与空间复核",
      color: "#7dd3fc",
      defaults: {
        name: { value: "" },
        casesText: { value: "smoke_density >= 0.5\nsmoke_density >= 0.25" },
        outputs: { value: 3 }
      },
      inputs: 1,
      outputs: 3,
      icon: "font-awesome/fa-random",
      paletteLabel: "多路条件路由",
      label: function () { return this.name || "多路路由 (" + Math.max(1, (this.outputs || 2) - 1) + " 分支)"; },
      outputLabels: function (index) {
        var lines = String(this.casesText || "").split("\n").map(function (s) { return s.trim(); }).filter(Boolean);
        if (index < lines.length) {
          return "分支 " + (index + 1) + " (" + lines[index] + ")";
        }
        return "默认兜底 (default)";
      },
      oneditprepare: function () {
        renderExpressionChips($("#fp-switch-chips"), $("#node-input-casesText"), "multiline");
      },
      oneditsave: function () {
        var lines = String($("#node-input-casesText").val() || "")
          .split("\n")
          .map(function (s) { return s.trim(); })
          .filter(Boolean);
        this.outputs = Math.max(2, lines.length + 1);
      }
    });

    RED.nodes.registerType("logic.window", {
      category: "逻辑与空间复核",
      color: "#93c5fd",
      defaults: {
        name: { value: "" },
        expression: { value: "" },
        durationSeconds: { value: 30 },
        withinSeconds: { value: 0 },
        count: { value: 0 },
        property: { value: "" },
        delta: { value: 0 },
        cooldownSeconds: { value: 60 }
      },
      inputs: 1,
      outputs: 1,
      icon: "font-awesome/fa-area-chart",
      paletteLabel: "防抖与跳变窗口",
      label: function () {
        if (this.name) return this.name;
        if (this.property && Number(this.delta) > 0) return this.property + " 跳变>=" + this.delta;
        if (Number(this.count) > 0) return (this.withinSeconds || 60) + "s 累计 " + this.count + " 次";
        return "持续 " + (this.durationSeconds || 30) + "s 防抖";
      },
      outputLabels: ["满足时间窗 (pass)"],
      oneditprepare: function () {
        var node = this;
        var $kind = $("#fp-window-kind");
        if (node.property && Number(node.delta) > 0) {
          $kind.val("delta");
        } else if (Number(node.count) > 0) {
          $kind.val("count");
        } else {
          $kind.val("duration");
        }
        var syncKind = function () {
          var k = $kind.val();
          $(".fp-win-expr").toggle(k !== "delta");
          $(".fp-win-dur").toggle(k === "duration");
          $(".fp-win-cnt").toggle(k === "count" || k === "delta");
          $(".fp-win-only-cnt").toggle(k === "count");
          $(".fp-win-delta").toggle(k === "delta");
        };
        $kind.on("change", syncKind);
        syncKind();
        renderExpressionChips($("#fp-window-chips"), $("#node-input-expression"), "expr");
        renderExpressionChips($("#fp-window-prop-chips"), $("#node-input-property"), "propertyOnly");
      },
      oneditsave: function () {
        var k = $("#fp-window-kind").val();
        if (k === "duration") {
          $("#node-input-count").val(0);
          $("#node-input-property").val("");
          $("#node-input-delta").val(0);
          $("#node-input-withinSeconds").val(0);
        } else if (k === "count") {
          $("#node-input-durationSeconds").val(0);
          $("#node-input-property").val("");
          $("#node-input-delta").val(0);
        } else if (k === "delta") {
          $("#node-input-durationSeconds").val(0);
          $("#node-input-count").val(0);
          $("#node-input-expression").val("");
        }
      }
    });

    RED.nodes.registerType("logic.spatial_check", {
      category: "逻辑与空间复核",
      color: "#a5b4fc",
      defaults: {
        name: { value: "" },
        scope: { value: "SAME_FLOOR" },
        condition: { value: "temperature >= 55", required: true },
        withinSeconds: { value: 60 },
        minMatchedDevices: { value: 1 },
        excludeTriggerDevice: { value: true }
      },
      inputs: 1,
      outputs: 2,
      icon: "font-awesome/fa-building-o",
      paletteLabel: "空间复合确认",
      label: function () {
        if (this.name) return this.name;
        return (this.scope === "SAME_BUILDING" ? "同建筑复核" : "同楼层复核") + " · " + (this.condition || "");
      },
      outputLabels: ["空间复核命中 (matched)", "单点未命中 (unmatched)"],
      oneditprepare: function () {
        renderExpressionChips($("#fp-spatial-chips"), $("#node-input-condition"), "expr");
      }
    });

    // 3. 流控与数据加工
    RED.nodes.registerType("flow.delay", {
      category: "流控与数据加工",
      color: "#6ee7b7",
      defaults: {
        name: { value: "" },
        durationSeconds: { value: 30, required: true },
        recheck: { value: true }
      },
      inputs: 1,
      outputs: 1,
      icon: "font-awesome/fa-hourglass-half",
      paletteLabel: "持久化延时",
      label: function () { return this.name || ("延时 " + (this.durationSeconds || 30) + "s"); },
      outputLabels: ["延时结束 (out)"]
    });

    RED.nodes.registerType("flow.transform", {
      category: "流控与数据加工",
      color: "#6ee7b7",
      defaults: {
        name: { value: "" },
        fieldsJson: { value: '{"summary": "{{floorPath}} {{deviceName}} 异常上报"}' },
        replace: { value: false }
      },
      inputs: 1,
      outputs: 1,
      icon: "font-awesome/fa-sliders",
      paletteLabel: "字段模板加工",
      label: function () { return this.name || "字段模板加工"; },
      outputLabels: ["加工后报文 (out)"],
      oneditprepare: function () {
        renderExpressionChips($("#fp-transform-chips"), $("#node-input-fieldsJson"), "template");
      }
    });

    // 4. 消防联动动作
    RED.nodes.registerType("action.alarm", {
      category: "消防联动动作",
      color: "#fca5a5",
      defaults: {
        name: { value: "" },
        mode: { value: "TRIGGER" },
        level: { value: "HIGH" },
        alarmType: { value: "FIRE" },
        titleTemplate: { value: "{{floorPath}} {{deviceName}} 触发联动告警" },
        alarmNodeId: { value: "" }
      },
      inputs: 1,
      outputs: 1,
      icon: "font-awesome/fa-bullhorn",
      paletteLabel: "生成/恢复告警",
      align: "right",
      label: function () {
        if (this.name) return this.name;
        if (this.mode === "RECOVER") return "自动恢复消警";
        return "触发告警 · " + (this.level || "HIGH");
      },
      outputLabels: ["附带告警上下文 (out)"],
      oneditprepare: function () {
        var self = this;
        var candidates = [];
        RED.nodes.eachNode(function (n) {
          if (n.z === self.z && n.id !== self.id && n.type === "action.alarm" && n.mode !== "RECOVER") {
            candidates.push({ value: n.id, label: (n.name || "告警节点") + " (" + n.id + ")" });
          }
        });
        populateSelect($("#node-input-alarmNodeId"), candidates, self.alarmNodeId || "", "请选择同画布待恢复的告警节点");
        var toggleMode = function () {
          var isRec = $("#node-input-mode").val() === "RECOVER";
          $(".fp-alarm-trigger-rows").toggle(!isRec);
          $(".fp-alarm-recover-rows").toggle(isRec);
        };
        $("#node-input-mode").on("change", toggleMode);
        toggleMode();
        renderExpressionChips($("#fp-alarm-chips"), $("#node-input-titleTemplate"), "template");
      }
    });

    RED.nodes.registerType("action.camera", {
      category: "消防联动动作",
      color: "#c4b5fd",
      defaults: {
        name: { value: "" },
        mode: { value: "SNAPSHOT" },
        durationSeconds: { value: 15 }
      },
      inputs: 1,
      outputs: 1,
      icon: "font-awesome/fa-video-camera",
      paletteLabel: "视频抓拍/录证",
      align: "right",
      label: function () {
        if (this.name) return this.name;
        return this.mode === "CLIP" ? "联动录像 (" + (this.durationSeconds || 15) + "s)" : "联动摄像头抓拍";
      },
      outputLabels: ["取证完成 (out)"],
      oneditprepare: function () {
        var toggle = function () {
          $("#fp-camera-dur-row").toggle($("#node-input-mode").val() === "CLIP");
        };
        $("#node-input-mode").on("change", toggle);
        toggle();
      }
    });

    RED.nodes.registerType("action.device_cmd", {
      category: "消防联动动作",
      color: "#fda4af",
      defaults: {
        name: { value: "" },
        deviceId: { value: "@trigger", required: true },
        command: { value: "", required: true },
        dataJson: { value: "{}" }
      },
      inputs: 1,
      outputs: 2,
      icon: "font-awesome/fa-terminal",
      paletteLabel: "下发设备指令",
      align: "right",
      label: function () {
        if (this.name) return this.name;
        var target = this.deviceId === "@trigger" ? "当前设备" : (this.deviceId || "设备");
        return "指令 · " + target + (this.command ? ":" + this.command : "");
      },
      outputLabels: ["下发成功 (success)", "下发失败 (fail)"],
      oneditprepare: function () {
        var self = this;
        var $dev = $("#node-input-deviceId");
        var $cmdSel = $("#fp-cmd-select");
        var $cmdInput = $("#node-input-command");
        var $dataInput = $("#node-input-dataJson");

        fetchPlatformCatalog(false).then(function (cat) {
          var devOpts = [{ value: "@trigger", label: "当前触发设备 (@trigger 动态目标)" }];
          cat.devices.forEach(function (d) {
            devOpts.push({ value: d.id, label: (d.name || d.id) + " (" + d.id + ")" });
          });
          populateSelect($dev, devOpts, self.deviceId || "@trigger", null);

          var prodMap = {};
          cat.products.forEach(function (p) { prodMap[p.id] = p; });

          var refreshCommands = function () {
            var chosenDevId = $dev.val();
            var cmds = [];
            var seenCmd = {};
            var collectFromProduct = function (p) {
              var tm = (p && p.thingModel) || {};
              (tm.commands || []).forEach(function (cmd) {
                var id = cmd.identifier || cmd.id || cmd.command;
                if (!id || seenCmd[id]) return;
                seenCmd[id] = true;
                cmds.push({
                  value: id,
                  label: (cmd.name || id) + " (" + id + ")",
                  params: cmd.fields || cmd.inputData || cmd.params || cmd.parameters || []
                });
              });
            };
            if (chosenDevId && chosenDevId !== "@trigger") {
              var found = cat.devices.find(function (d) { return d.id === chosenDevId; });
              if (found && prodMap[found.productId]) {
                collectFromProduct(prodMap[found.productId]);
              }
            } else {
              cat.products.forEach(collectFromProduct);
            }
            populateSelect($cmdSel, cmds, $cmdInput.val() || "", cmds.length ? "从物模型选择指令（也可在下方手填）…" : "当前产品未定义物模型指令，请在下方直接填写标识符");
            $cmdSel.data("cmds", cmds);
          };

          $dev.off("change.fpcmd").on("change.fpcmd", refreshCommands);
          $cmdSel.off("change.fpcmd").on("change.fpcmd", function () {
            var val = $cmdSel.val();
            if (!val) return;
            $cmdInput.val(val).trigger("change");
            var cmds = $cmdSel.data("cmds") || [];
            var matched = cmds.find(function (c) { return c.value === val; });
            var curJson = ($dataInput.val() || "").trim();
            if (matched && Array.isArray(matched.params) && matched.params.length && (!curJson || curJson === "{}")) {
              var sample = {};
              matched.params.forEach(function (param) {
                var pid = param.identifier || param.id || param.field;
                if (!pid) return;
                sample[pid] = param.dataType === "boolean" ? true : (param.dataType === "number" || param.dataType === "integer" ? 1 : "");
              });
              $dataInput.val(JSON.stringify(sample, null, 2));
            }
          });
          refreshCommands();
        });
      }
    });

    RED.nodes.registerType("action.northbound", {
      category: "消防联动动作",
      color: "#c4b5fd",
      defaults: {
        name: { value: "" },
        mode: { value: "NOTIFY" },
        url: { value: "" },
        headersJson: { value: "{}" },
        envelope: { value: true }
      },
      inputs: 1,
      outputs: 2,
      icon: "font-awesome/fa-paper-plane",
      paletteLabel: "通知 / AI / 北向",
      align: "right",
      label: function () {
        if (this.name) return this.name;
        var names = {
          NOTIFY: "发送平台告警通知",
          AI_DIAGNOSIS: "启动云端 AI 归因",
          WEBHOOK: "HTTP Webhook 推送",
          MQTT: "MQTT 北向桥接",
          KAFKA: "Kafka 北向桥接"
        };
        return names[this.mode] || "北向联动";
      },
      outputLabels: ["执行成功 (success)", "执行失败 (fail)"],
      oneditprepare: function () {
        var toggle = function () {
          var m = $("#node-input-mode").val();
          var needUrl = m === "WEBHOOK" || m === "MQTT" || m === "KAFKA";
          $(".fp-nb-url").toggle(needUrl);
          $(".fp-nb-headers").toggle(m === "WEBHOOK");
          $(".fp-nb-env").toggle(needUrl);
        };
        $("#node-input-mode").on("change", toggle);
        toggle();
      }
    });
  };
})();
