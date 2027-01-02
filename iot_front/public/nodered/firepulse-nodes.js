(function () {
  "use strict";

  var DEVICE_CATEGORIES = [
    { value: "", label: "全部设备品类" },
    { value: "smoke_detector", label: "感烟探测器 (smoke_detector)" },
    { value: "heat_detector", label: "感温探测器 (heat_detector)" },
    { value: "gas_detector", label: "可燃气体传感器 (gas_detector)" },
    { value: "electrical_fire", label: "电气监控传感器 (electrical_fire)" },
    { value: "water_pressure", label: "管网水压传感器 (water_pressure)" },
    { value: "liquid_level", label: "水池/水箱液位计 (liquid_level)" },
    { value: "fire_hydrant", label: "智能消火栓 (fire_hydrant)" },
    { value: "fire_panel", label: "网关/控制器主机 (fire_panel)" },
    { value: "sensor", label: "通用传感器 (sensor)" }
  ];

  var COMMON_TELEMETRY_CHIPS = [
    { field: "temperature", label: "温度 temperature", sample: "temperature >= 20 && temperature <= 80" },
    { field: "pressure", label: "水压 pressure", sample: "pressure > 100" },
    { field: "smoke_density", label: "烟雾浓度 smoke_density", sample: "smoke_density > 0.05" },
    { field: "liquid_level", label: "液位 liquid_level", sample: "liquid_level >= 0.5" },
    { field: "residual_current", label: "剩余电流 residual_current", sample: "residual_current > 50" },
    { field: "battery", label: "电量 battery", sample: "battery >= 10" },
    { field: "deviceCategory", label: "品类 deviceCategory", sample: 'deviceCategory == "water_pressure"' }
  ];

  var TEMPLATE_VAR_CHIPS = [
    { token: "{{deviceId}}", label: "设备编号" },
    { token: "{{deviceName}}", label: "设备名称" },
    { token: "{{productId}}", label: "产品编号" },
    { token: "{{deviceCategory}}", label: "设备品类" },
    { token: "{{unitName}}", label: "单位名称" },
    { token: "{{buildingName}}", label: "建筑名称" },
    { token: "{{floorName}}", label: "楼层名称" },
    { token: "{{timestamp}}", label: "时间戳" }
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
      populateSelect($cat, DEVICE_CATEGORIES.slice(1), node.deviceCategory || "", "全部设备品类");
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
                bldgs.push({ value: b.id, label: (uid ? "" : (u.name || u.id) + " / ") + (b.name || b.id) });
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

  function collectProductChips() {
    var chips = [];
    var seen = {};
    catalog.products.forEach(function (p) {
      var tm = p.thingModel || {};
      (tm.properties || []).forEach(function (prop) {
        var id = prop.identifier || prop.id || prop.field;
        if (!id || seen[id]) return;
        seen[id] = true;
        var unit = prop.unit ? "(" + prop.unit + ")" : "";
        var sample = id + " > " + (prop.min != null ? prop.min : 0);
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

  function renderChips($container, $input, mode) {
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
          } else if (mode === "csv") {
            $input.val(cur ? cur.replace(/,\s*$/, "") + ", " + item.field : item.field).trigger("change").trigger("focus");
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
      var text = "→ " + (tr.port || "已过滤拦截") + " · " + (tr.micros || 0) + "μs";
      if (tr.error) {
        fill = "red";
        shape = "ring";
        text = tr.error;
      } else if (!tr.port || tr.port === "false" || tr.port === "dirty") {
        fill = tr.port === "dirty" ? "yellow" : "grey";
        shape = "ring";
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
    RED.notify("正在试运行数据源「" + escapeHtml(node.name || node.type) + "」…", { type: "compact", timeout: 1800 });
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
        RED.notify("试运行完成：共经过 " + list.length + " 个处理节点（右侧调试栏可查看每步清洗/转换前后 JSON）", {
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
      '<div class="fp-form-section-title"><span>接入设备范围筛选（留空接入全部设备）</span></div>' +
      '<div class="form-row"><label for="node-input-productId"><i class="fa fa-cube"></i> 产品模板</label><select id="node-input-productId"></select></div>' +
      '<div class="form-row"><label for="node-input-deviceCategory"><i class="fa fa-tags"></i> 设备品类</label><select id="node-input-deviceCategory"></select></div>' +
      '<div class="form-row"><label for="node-input-unitId"><i class="fa fa-sitemap"></i> 联网单位</label><select id="node-input-unitId"></select></div>' +
      '<div class="form-row"><label for="node-input-buildingId"><i class="fa fa-building-o"></i> 建筑楼栋</label><select id="node-input-buildingId"></select></div>' +
      '<div class="form-row"><label for="node-input-floorId"><i class="fa fa-bars"></i> 所属楼层</label><select id="node-input-floorId"></select></div>' +
      '<div class="form-row"><label for="node-input-deviceIds"><i class="fa fa-hdd-o"></i> 指定设备</label><input type="text" id="node-input-deviceIds" placeholder="可选：多个设备编号用逗号分隔" /></div>' +
    '</div>';

  var TEMPLATES = {
    "trigger.telemetry":
      '<div class="fp-editor-dialog">' +
        '<div class="fp-form-section">' +
          '<div class="fp-form-section-title"><span>设备遥测/事件数据接入</span><span class="fp-badge-stage1">实时流输入</span></div>' +
          '<div class="form-row"><label for="node-input-name"><i class="fa fa-tag"></i> 节点名称</label><input type="text" id="node-input-name" placeholder="例如：全量传感器遥测接入" /></div>' +
          '<p class="fp-form-hint">实时订阅经协议包解码后的标准设备消息（属性与事件），作为数据清洗、转换与北向流转的起点。点击节点左侧方钮可一键注入样例报文调试整条流水线。</p>' +
        '</div>' +
        SCOPE_FILTER_HTML +
      '</div>',

    "trigger.device_state":
      '<div class="fp-editor-dialog">' +
        '<div class="fp-form-section">' +
          '<div class="fp-form-section-title"><span>设备上下线状态流接入</span><span class="fp-badge-stage1">状态流输入</span></div>' +
          '<div class="form-row"><label for="node-input-name"><i class="fa fa-tag"></i> 节点名称</label><input type="text" id="node-input-name" placeholder="例如：设备上下线事件" /></div>' +
          '<div class="form-row"><label for="node-input-event"><i class="fa fa-exchange"></i> 筛选状态</label>' +
            '<select id="node-input-event">' +
              '<option value="">全部状态变更 (ONLINE / OFFLINE / ALARM)</option>' +
              '<option value="ONLINE">设备上线 (ONLINE)</option>' +
              '<option value="OFFLINE">设备离线 (OFFLINE)</option>' +
            '</select>' +
          '</div>' +
        '</div>' +
        SCOPE_FILTER_HTML +
      '</div>',

    "trigger.cron":
      '<div class="fp-editor-dialog">' +
        '<div class="fp-form-section">' +
          '<div class="fp-form-section-title"><span>定时设备最新快照采集</span><span class="fp-badge-stage1">定时批流输入</span></div>' +
          '<div class="form-row"><label for="node-input-name"><i class="fa fa-tag"></i> 节点名称</label><input type="text" id="node-input-name" placeholder="例如：每 15 分钟采集快照" /></div>' +
          '<div class="form-row"><label for="node-input-cron"><i class="fa fa-calendar"></i> Cron 表达式</label><input type="text" id="node-input-cron" placeholder="分 时 日 月 周（北京时间），如 */15 * * * *" /></div>' +
          '<div class="fp-chip-bar" id="fp-cron-presets"></div>' +
          '<p class="fp-form-hint">定时拉取匹配范围内每台设备的最新遥测快照注入下游管道，适用于向 Kafka 数据湖定期汇聚标准宽表快照。</p>' +
        '</div>' +
        SCOPE_FILTER_HTML +
      '</div>',

    "flow.clean":
      '<div class="fp-editor-dialog">' +
        '<div class="fp-form-section">' +
          '<div class="fp-form-section-title"><span>空值剔除、黑白名单裁剪与量程越界清洗</span><span class="fp-badge-stage1">微秒级清洗</span></div>' +
          '<div class="form-row"><label for="node-input-name"><i class="fa fa-tag"></i> 节点名称</label><input type="text" id="node-input-name" placeholder="例如：传感器脏数据与越界清洗" /></div>' +
          '<div class="form-row"><label for="node-input-dropNulls"><i class="fa fa-eraser"></i> 空值/NaN 清理</label><input type="checkbox" id="node-input-dropNulls" /> <span class="fp-form-hint">自动剔除 null、空字符串与无效浮点数</span></div>' +
          '<div class="form-row"><label for="node-input-keepFields"><i class="fa fa-check-square-o"></i> 白名单保留</label><input type="text" id="node-input-keepFields" placeholder="可选：仅保留这些字段（逗号分隔），留空保留全部" /></div>' +
          '<div class="fp-chip-bar" id="fp-clean-keep-chips"></div>' +
          '<div class="form-row"><label for="node-input-dropFields"><i class="fa fa-minus-square-o"></i> 黑名单剔除</label><input type="text" id="node-input-dropFields" placeholder="可选：要剔除的冗余/调试字段，如 raw_hex, debug_seq" /></div>' +
          '<div class="form-row"><label for="node-input-defaultsJson"><i class="fa fa-magic"></i> 缺省值补全</label><input type="text" id="node-input-defaultsJson" placeholder=\'可选 JSON，如 {"battery": 100, "unit": "kPa"}\' /></div>' +
        '</div>' +
        '<div class="fp-form-section">' +
          '<div class="fp-form-section-title"><span>物理量程合规校验（防硬件故障乱码污染下游）</span></div>' +
          '<div class="form-row"><label for="node-input-rangePolicy"><i class="fa fa-shield"></i> 越界处置策略</label>' +
            '<select id="node-input-rangePolicy">' +
              '<option value="DROP_MSG">拦截整条脏数据并转入端口 2 (dirty)</option>' +
              '<option value="DROP_FIELD">仅剔除越界异常字段，其余合规字段继续放行</option>' +
              '<option value="CLAMP">钳位修正至最小/最大边界值后放行</option>' +
            '</select>' +
          '</div>' +
          '<div class="form-row"><label for="node-input-rangesText"><i class="fa fa-sliders"></i> 字段量程规则</label><textarea id="node-input-rangesText" rows="4" placeholder="每行一条 字段名: 最小值..最大值，例如：\ntemperature: -40..150\npressure: 0..2500\nbattery: 0..100"></textarea></div>' +
          '<p class="fp-form-hint">输出端口 1 为<strong>合规干净数据 (clean)</strong>，端口 2 为<strong>被拦截脏数据 (dirty)</strong>（可接隔离 Kafka Topic 或不连线直接丢弃）。</p>' +
        '</div>' +
      '</div>',

    "flow.dedup":
      '<div class="fp-editor-dialog">' +
        '<div class="fp-form-section">' +
          '<div class="fp-form-section-title"><span>变化上报与死区去重降噪 (RBE)</span><span class="fp-badge-stage1">每设备独立去重</span></div>' +
          '<div class="form-row"><label for="node-input-name"><i class="fa fa-tag"></i> 节点名称</label><input type="text" id="node-input-name" placeholder="例如：温度 ±0.5℃ 死区去重" /></div>' +
          '<div class="form-row"><label for="node-input-property"><i class="fa fa-crosshairs"></i> 监控属性名</label><input type="text" id="node-input-property" placeholder="留空对比整包 JSON 指纹；或填单个测点如 temperature" /></div>' +
          '<div class="fp-chip-bar" id="fp-dedup-chips"></div>' +
          '<div class="form-row"><label for="node-input-deadband"><i class="fa fa-compress"></i> 数值死区阈值</label><input type="number" step="any" min="0" id="node-input-deadband" placeholder="0 表示有变化即放行；如 0.5 表示变化 >= 0.5 才放行" /></div>' +
          '<div class="form-row"><label for="node-input-maxSilenceSeconds"><i class="fa fa-clock-o"></i> 最大静默秒数</label><input type="number" min="0" id="node-input-maxSilenceSeconds" placeholder="如 300（即使数值未变，每满 300 秒也强制放行一次保活）" /></div>' +
        '</div>' +
      '</div>',

    "flow.transform":
      '<div class="fp-editor-dialog">' +
        '<div class="fp-form-section">' +
          '<div class="fp-form-section-title"><span>字段重命名、线性单位换算与空间元数据富化</span><span class="fp-badge-stage1">结构化 ETL</span></div>' +
          '<div class="form-row"><label for="node-input-name"><i class="fa fa-tag"></i> 节点名称</label><input type="text" id="node-input-name" placeholder="例如：单位换算与空间标签注入" /></div>' +
          '<div class="form-row"><label for="node-input-renameJson"><i class="fa fa-exchange"></i> 字段重命名</label><input type="text" id="node-input-renameJson" placeholder=\'可选 JSON，如 {"temp": "temperature_c", "bat": "battery_pct"}\' /></div>' +
          '<div class="form-row"><label for="node-input-computesText"><i class="fa fa-calculator"></i> 数值单位换算</label><textarea id="node-input-computesText" rows="4" placeholder="每行一条 目标字段 = 源字段 * 系数 + 偏移 @保留小数位，例如：\npressure_mpa = pressure * 0.001 @3\ntemp_f = temperature * 1.8 + 32 @1"></textarea></div>' +
          '<div class="form-row"><label for="node-input-fieldsJson"><i class="fa fa-plus-circle"></i> 注入/映射字段</label><textarea id="node-input-fieldsJson" rows="4" placeholder=\'{"deviceName": "{{deviceName}}", "building": "{{buildingName}}", "floor": "{{floorName}}"}\'></textarea></div>' +
          '<div class="fp-chip-bar" id="fp-transform-chips"></div>' +
          '<div class="form-row"><label for="node-input-replace"><i class="fa fa-refresh"></i> 仅输出新结构</label><input type="checkbox" id="node-input-replace" /> <span class="fp-form-hint">勾选后丢弃原始测点，仅保留上方换算与映射定义的目标字段</span></div>' +
        '</div>' +
      '</div>',

    "logic.filter":
      '<div class="fp-editor-dialog">' +
        '<div class="fp-form-section">' +
          '<div class="fp-form-section-title"><span>条件表达式过滤</span><span class="fp-badge-stage1">微秒级过滤</span></div>' +
          '<div class="form-row"><label for="node-input-name"><i class="fa fa-tag"></i> 节点名称</label><input type="text" id="node-input-name" placeholder="例如：仅保留有效压力数据" /></div>' +
          '<div class="form-row"><label for="node-input-expression"><i class="fa fa-code"></i> 过滤条件</label><input type="text" id="node-input-expression" placeholder="例如：pressure > 0 && battery >= 10" /></div>' +
          '<div class="fp-chip-bar" id="fp-filter-chips"></div>' +
          '<div class="form-row"><label for="node-input-activeStart"><i class="fa fa-sun-o"></i> 生效开始时间</label><input type="text" id="node-input-activeStart" placeholder="可选 HH:MM，留空全天生效" /></div>' +
          '<div class="form-row"><label for="node-input-activeEnd"><i class="fa fa-moon-o"></i> 生效结束时间</label><input type="text" id="node-input-activeEnd" placeholder="可选 HH:MM" /></div>' +
          '<p class="fp-form-hint">端口 1 为<strong>满足条件 (true)</strong>，端口 2 为<strong>不满足条件 (false)</strong>。</p>' +
        '</div>' +
      '</div>',

    "logic.switch":
      '<div class="fp-editor-dialog">' +
        '<div class="fp-form-section">' +
          '<div class="fp-form-section-title"><span>多路条件分流路由</span><span class="fp-badge-stage1">动态多端口</span></div>' +
          '<div class="form-row"><label for="node-input-name"><i class="fa fa-tag"></i> 节点名称</label><input type="text" id="node-input-name" placeholder="例如：按设备品类分流" /></div>' +
          '<div class="form-row"><label for="node-input-casesText"><i class="fa fa-random"></i> 分流规则</label><textarea id="node-input-casesText" rows="5" placeholder=\'每行一条分支条件，例如：\ndeviceCategory == "water_pressure"\ndeviceCategory == "electrical_fire"\'></textarea></div>' +
          '<div class="fp-chip-bar" id="fp-switch-chips"></div>' +
          '<p class="fp-form-hint">保存后自动生成 <code>N + 1</code> 个输出端口，按顺序命中首个满足条件的分支，全部未命中走末尾 <code>default</code> 端口。</p>' +
        '</div>' +
      '</div>',

    "logic.window":
      '<div class="fp-editor-dialog">' +
        '<div class="fp-form-section">' +
          '<div class="fp-form-section-title"><span>时间窗限流采样 / 突变量过滤</span><span class="fp-badge-stage1">状态时间窗</span></div>' +
          '<div class="form-row"><label for="node-input-name"><i class="fa fa-tag"></i> 节点名称</label><input type="text" id="node-input-name" placeholder="例如：每设备 60s 限流采样一次" /></div>' +
          '<div class="form-row"><label for="fp-window-kind"><i class="fa fa-sliders"></i> 窗口模式</label>' +
            '<select id="fp-window-kind">' +
              '<option value="throttle">冷却限流 / 持续防抖（限制每台设备最大转发频率）</option>' +
              '<option value="count">滑动窗累计次数放行</option>' +
              '<option value="delta">滑动窗数值突变量（跳变 >= Δ 才放行）</option>' +
            '</select>' +
          '</div>' +
          '<div class="form-row fp-win-expr"><label for="node-input-expression"><i class="fa fa-code"></i> 前置条件</label><input type="text" id="node-input-expression" placeholder="可选过滤表达式，留空代表所有到达报文" /></div>' +
          '<div class="form-row fp-win-dur"><label for="node-input-durationSeconds"><i class="fa fa-clock-o"></i> 持续秒数</label><input type="number" id="node-input-durationSeconds" min="0" placeholder="0 表示立即放行，仅按下方冷却间隔限流" /></div>' +
          '<div class="form-row fp-win-cnt"><label for="node-input-withinSeconds"><i class="fa fa-arrows-h"></i> 统计时间窗(秒)</label><input type="number" id="node-input-withinSeconds" min="1" placeholder="例如：60" /></div>' +
          '<div class="form-row fp-win-only-cnt"><label for="node-input-count"><i class="fa fa-hashtag"></i> 累计次数</label><input type="number" id="node-input-count" min="1" placeholder="例如：5" /></div>' +
          '<div class="form-row fp-win-delta"><label for="node-input-property"><i class="fa fa-line-chart"></i> 监测属性名</label><input type="text" id="node-input-property" placeholder="例如：temperature" /></div>' +
          '<div class="form-row fp-win-delta"><label for="node-input-delta"><i class="fa fa-bolt"></i> 突变阈值 Δ</label><input type="number" step="any" id="node-input-delta" min="0.001" placeholder="例如：5.0" /></div>' +
          '<div class="form-row"><label for="node-input-cooldownSeconds"><i class="fa fa-hourglass-o"></i> 采样最小间隔(秒)</label><input type="number" id="node-input-cooldownSeconds" min="0" placeholder="如 60 表示每台设备每 60 秒最多放行 1 条" /></div>' +
        '</div>' +
      '</div>',

    "output.kafka":
      '<div class="fp-editor-dialog">' +
        '<div class="fp-form-section">' +
          '<div class="fp-form-section-title"><span>转发数据到 Kafka / Redpanda</span><span class="fp-badge-stage2">可靠异步投递</span></div>' +
          '<div class="form-row"><label for="node-input-name"><i class="fa fa-tag"></i> 节点名称</label><input type="text" id="node-input-name" placeholder="例如：推送数据湖 Kafka" /></div>' +
          '<div class="form-row"><label for="node-input-brokers"><i class="fa fa-server"></i> Kafka Brokers</label><input type="text" id="node-input-brokers" placeholder="留空默认使用平台 Kafka；或填外部集群 host1:9092,host2:9092" /></div>' +
          '<div class="form-row"><label for="node-input-topic"><i class="fa fa-random"></i> 目标 Topic</label><input type="text" id="node-input-topic" placeholder="例如：iot.telemetry.cleaned 或 iot.ods.{{deviceCategory}}" /></div>' +
          '<div class="form-row"><label for="node-input-keyTemplate"><i class="fa fa-key"></i> 分区 Key 模板</label><input type="text" id="node-input-keyTemplate" placeholder="默认 {{deviceId}}（保证同设备严格有序）" /></div>' +
          '<div class="fp-chip-bar" id="fp-kafka-chips"></div>' +
          '<div class="form-row"><label for="node-input-envelope"><i class="fa fa-envelope-o"></i> 附带元数据信封</label><input type="checkbox" id="node-input-envelope" /> <span class="fp-form-hint">勾选输出 {deviceId, productId, location, timestamp, properties}；不勾选仅输出纯净 properties JSON</span></div>' +
        '</div>' +
      '</div>',

    "output.mqtt":
      '<div class="fp-editor-dialog">' +
        '<div class="fp-form-section">' +
          '<div class="fp-form-section-title"><span>转发数据到 MQTT Broker</span><span class="fp-badge-stage2">可靠异步投递</span></div>' +
          '<div class="form-row"><label for="node-input-name"><i class="fa fa-tag"></i> 节点名称</label><input type="text" id="node-input-name" placeholder="例如：发布清洗主题至 MQTT" /></div>' +
          '<div class="form-row"><label for="node-input-brokers"><i class="fa fa-server"></i> MQTT Broker</label><input type="text" id="node-input-brokers" placeholder="留空默认使用平台 EMQX；或填外部 tcp://host:1883 / ssl://host:8883" /></div>' +
          '<div class="form-row"><label for="node-input-topic"><i class="fa fa-share-alt"></i> 发布 Topic</label><input type="text" id="node-input-topic" placeholder="例如：iot/cleaned/{{productId}}/{{deviceId}}" /></div>' +
          '<div class="fp-chip-bar" id="fp-mqtt-chips"></div>' +
          '<div class="form-row"><label for="node-input-qos"><i class="fa fa-signal"></i> QoS 等级</label>' +
            '<select id="node-input-qos">' +
              '<option value="0">QoS 0（最多一次，最高吞吐）</option>' +
              '<option value="1">QoS 1（至少一次确认）</option>' +
            '</select>' +
          '</div>' +
          '<div class="form-row"><label for="node-input-retained"><i class="fa fa-thumb-tack"></i> Retain 保留消息</label><input type="checkbox" id="node-input-retained" /> <span class="fp-form-hint">新订阅者接入立即收到该设备最后一条清洗快照</span></div>' +
          '<div class="form-row"><label for="node-input-username"><i class="fa fa-user"></i> 外部账号(可选)</label><input type="text" id="node-input-username" placeholder="连接外部 MQTT Broker 时选填" /></div>' +
          '<div class="form-row"><label for="node-input-password"><i class="fa fa-lock"></i> 外部密码(可选)</label><input type="password" id="node-input-password" placeholder="连接外部 MQTT Broker 时选填" /></div>' +
          '<div class="form-row"><label for="node-input-envelope"><i class="fa fa-envelope-o"></i> 附带元数据信封</label><input type="checkbox" id="node-input-envelope" /> <span class="fp-form-hint">勾选输出完整设备与空间元数据信封；不勾选仅输出清洗后属性对象</span></div>' +
        '</div>' +
      '</div>',

    "output.http":
      '<div class="fp-editor-dialog">' +
        '<div class="fp-form-section">' +
          '<div class="fp-form-section-title"><span>转发数据到 HTTP / Webhook 接口</span><span class="fp-badge-stage2">可靠异步投递</span></div>' +
          '<div class="form-row"><label for="node-input-name"><i class="fa fa-tag"></i> 节点名称</label><input type="text" id="node-input-name" placeholder="例如：推送第三方数据中台 API" /></div>' +
          '<div class="form-row"><label for="node-input-method"><i class="fa fa-send-o"></i> 请求方法</label>' +
            '<select id="node-input-method">' +
              '<option value="POST">POST</option>' +
              '<option value="PUT">PUT</option>' +
            '</select>' +
          '</div>' +
          '<div class="form-row"><label for="node-input-url"><i class="fa fa-globe"></i> 目标 URL</label><input type="text" id="node-input-url" placeholder="https://data-hub.example.com/api/ingest" /></div>' +
          '<div class="form-row"><label for="node-input-headersJson"><i class="fa fa-key"></i> 自定义请求头</label><textarea id="node-input-headersJson" rows="3" placeholder=\'{"Authorization": "Bearer ...", "X-Source": "firepulse"}\'></textarea></div>' +
          '<div class="form-row"><label for="node-input-envelope"><i class="fa fa-envelope-o"></i> 附带元数据信封</label><input type="checkbox" id="node-input-envelope" /> <span class="fp-form-hint">附带设备名称、产品、建筑楼层与时间戳完整信封</span></div>' +
        '</div>' +
      '</div>'
  };

  var HELPS = {
    "trigger.telemetry": "<p>实时接入设备上报并经协议包解码后的标准遥测/事件数据流，支持按产品、品类、建筑楼层或指定设备过滤。</p>",
    "trigger.device_state": "<p>接入设备上线（<code>ONLINE</code>）、离线（<code>OFFLINE</code>）状态变更流，可用于向外部 MQTT/Kafka 实时同步设备在线状态表。</p>",
    "trigger.cron": "<p>按 Cron 周期拉取设备最新遥测属性快照，适合定时向 Kafka 数据仓库汇聚标准快照。</p>",
    "flow.clean": "<p>专用于设备原始遥测清洗：支持剔除 <code>null</code>/空串/<code>NaN</code>、白名单字段裁剪、黑名单剔除调试脏字段、缺省值补全，以及按物理量程（如 <code>temperature: -40..150</code>）拦截越界乱码或钳位修正。</p>",
    "flow.dedup": "<p>变化上报（RBE）与死区消抖：仅当测点数值变化超过死区阈值（或超过最大静默保活秒数）时才放行，大幅降低下游 Kafka / MQTT 存储与带宽压力。</p>",
    "flow.transform": "<p>结构化数据转换：支持字段重命名、线性单位换算与小数精度舍入（如 <code>pressure_mpa = pressure * 0.001 @3</code>），以及注入单位/建筑/楼层等空间台账元数据标签。</p>",
    "logic.filter": "<p>按条件表达式过滤数据流，满足条件走端口 1（<code>true</code>），不满足走端口 2（<code>false</code>）。</p>",
    "logic.switch": "<p>多路分流路由器：按顺序匹配多条表达式，将不同设备或区间的数据拆分转发至不同的下游 Kafka / MQTT 主题。</p>",
    "logic.window": "<p>按设备维度执行最小采样间隔限流（Throttle）、持续窗口防抖或突变量筛选。</p>",
    "output.kafka": "<p>将清洗转换后的 JSON 数据实时投递至平台内置 Kafka/Redpanda 或自定义外部 Kafka 集群（支持单机模式直连外部 Kafka）。禁止投递回 <code>fp.*</code> 内部保留队列。</p>",
    "output.mqtt": "<p>将清洗转换后的 JSON 数据发布至平台内置 EMQX 或自定义外部 MQTT Broker，支持 <code>{{productId}}</code> / <code>{{deviceId}}</code> 动态主题、QoS 0/1 与 Retain 保留消息。</p>",
    "output.http": "<p>通过 HTTP POST/PUT 将 JSON 数据推送至外部数据中台、时序库或第三方 Webhook 接口。</p>"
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
    if (!$cfgRoot.length) $cfgRoot = $("body");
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

    // 一、数据源输入
    RED.nodes.registerType("trigger.telemetry", {
      category: "数据源输入",
      color: "#fbbf24",
      defaults: commonDefaults(),
      inputs: 0,
      outputs: 1,
      icon: "font-awesome/fa-rss",
      paletteLabel: "设备数据接入",
      label: function () { return this.name || (this.deviceCategory ? "数据接入 · " + this.deviceCategory : "设备数据接入"); },
      outputLabels: ["原始标准报文 (out)"],
      button: triggerButton,
      oneditprepare: function () { bindScopeSelectors(this); }
    });

    RED.nodes.registerType("trigger.device_state", {
      category: "数据源输入",
      color: "#fbbf24",
      defaults: commonDefaults({ event: { value: "" } }),
      inputs: 0,
      outputs: 1,
      icon: "font-awesome/fa-heartbeat",
      paletteLabel: "上下线状态流",
      label: function () { return this.name || ("状态流 · " + (this.event || "全部")); },
      outputLabels: ["状态变更报文 (out)"],
      button: triggerButton,
      oneditprepare: function () { bindScopeSelectors(this); }
    });

    RED.nodes.registerType("trigger.cron", {
      category: "数据源输入",
      color: "#f59e0b",
      defaults: commonDefaults({ cron: { value: "*/15 * * * *" } }),
      inputs: 0,
      outputs: 1,
      icon: "font-awesome/fa-clock-o",
      paletteLabel: "定时快照采集",
      label: function () { return this.name || ("定时采集 · " + (this.cron || "*/15 * * * *")); },
      outputLabels: ["最新测点快照 (out)"],
      button: triggerButton,
      oneditprepare: function () {
        bindScopeSelectors(this);
        var $bar = $("#fp-cron-presets").empty();
        [
          { label: "每 5 分钟", val: "*/5 * * * *" },
          { label: "每 15 分钟", val: "*/15 * * * *" },
          { label: "每小时整点", val: "0 * * * *" },
          { label: "每日零点", val: "0 0 * * *" }
        ].forEach(function (p) {
          $("<span>", { class: "fp-chip", text: p.label + " (" + p.val + ")" })
            .on("click", function () { $("#node-input-cron").val(p.val).trigger("change"); })
            .appendTo($bar);
        });
      }
    });

    // 二、数据清洗与转换
    RED.nodes.registerType("flow.clean", {
      category: "数据清洗与转换",
      color: "#6ee7b7",
      defaults: {
        name: { value: "" },
        dropNulls: { value: true },
        keepFields: { value: "" },
        dropFields: { value: "" },
        defaultsJson: { value: "{}" },
        rangePolicy: { value: "DROP_MSG" },
        rangesText: { value: "" }
      },
      inputs: 1,
      outputs: 2,
      icon: "font-awesome/fa-medkit",
      paletteLabel: "数据清洗",
      label: function () { return this.name || "异常值与空值清洗"; },
      outputLabels: ["合规干净数据 (clean)", "拦截脏数据 (dirty)"],
      oneditprepare: function () {
        renderChips($("#fp-clean-keep-chips"), $("#node-input-keepFields"), "csv");
      }
    });

    RED.nodes.registerType("flow.dedup", {
      category: "数据清洗与转换",
      color: "#6ee7b7",
      defaults: {
        name: { value: "" },
        property: { value: "" },
        deadband: { value: 0 },
        maxSilenceSeconds: { value: 300 }
      },
      inputs: 1,
      outputs: 1,
      icon: "font-awesome/fa-compress",
      paletteLabel: "死区去重 (RBE)",
      label: function () {
        if (this.name) return this.name;
        if (this.property && Number(this.deadband) > 0) return this.property + " 死区±" + this.deadband;
        return this.property ? ("变化放行 · " + this.property) : "整包去重 (RBE)";
      },
      outputLabels: ["去重后数据 (out)"],
      oneditprepare: function () {
        renderChips($("#fp-dedup-chips"), $("#node-input-property"), "propertyOnly");
      }
    });

    RED.nodes.registerType("flow.transform", {
      category: "数据清洗与转换",
      color: "#34d399",
      defaults: {
        name: { value: "" },
        renameJson: { value: "{}" },
        computesText: { value: "" },
        fieldsJson: { value: "{}" },
        replace: { value: false }
      },
      inputs: 1,
      outputs: 1,
      icon: "font-awesome/fa-sliders",
      paletteLabel: "字段转换与换算",
      label: function () { return this.name || "字段转换与单位换算"; },
      outputLabels: ["转换后报文 (out)"],
      oneditprepare: function () {
        renderChips($("#fp-transform-chips"), $("#node-input-fieldsJson"), "template");
      }
    });

    // 三、条件过滤与分流
    RED.nodes.registerType("logic.filter", {
      category: "条件过滤与分流",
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
      paletteLabel: "条件过滤",
      label: function () { return this.name || this.expression || "条件过滤"; },
      outputLabels: ["满足条件 (true)", "不满足 (false)"],
      oneditprepare: function () {
        renderChips($("#fp-filter-chips"), $("#node-input-expression"), "expr");
      }
    });

    RED.nodes.registerType("logic.switch", {
      category: "条件过滤与分流",
      color: "#7dd3fc",
      defaults: {
        name: { value: "" },
        casesText: { value: 'deviceCategory == "water_pressure"\ndeviceCategory == "electrical_fire"' },
        outputs: { value: 3 }
      },
      inputs: 1,
      outputs: 3,
      icon: "font-awesome/fa-random",
      paletteLabel: "多路条件分流",
      label: function () { return this.name || "多路分流 (" + Math.max(1, (this.outputs || 2) - 1) + " 路)"; },
      outputLabels: function (index) {
        var lines = String(this.casesText || "").split("\n").map(function (s) { return s.trim(); }).filter(Boolean);
        if (index < lines.length) return "分支 " + (index + 1) + " (" + lines[index] + ")";
        return "默认兜底 (default)";
      },
      oneditprepare: function () {
        renderChips($("#fp-switch-chips"), $("#node-input-casesText"), "multiline");
      },
      oneditsave: function () {
        var lines = String($("#node-input-casesText").val() || "").split("\n").map(function (s) { return s.trim(); }).filter(Boolean);
        this.outputs = Math.max(2, lines.length + 1);
      }
    });

    RED.nodes.registerType("logic.window", {
      category: "条件过滤与分流",
      color: "#93c5fd",
      defaults: {
        name: { value: "" },
        expression: { value: "" },
        durationSeconds: { value: 0 },
        withinSeconds: { value: 0 },
        count: { value: 0 },
        property: { value: "" },
        delta: { value: 0 },
        cooldownSeconds: { value: 60 }
      },
      inputs: 1,
      outputs: 1,
      icon: "font-awesome/fa-hourglass-half",
      paletteLabel: "限流采样与窗口",
      label: function () {
        if (this.name) return this.name;
        if (this.property && Number(this.delta) > 0) return this.property + " 突变>=" + this.delta;
        if (Number(this.cooldownSeconds) > 0 && !Number(this.durationSeconds)) return "采样限流 " + this.cooldownSeconds + "s/条";
        return "时间窗过滤";
      },
      outputLabels: ["放行数据 (pass)"],
      oneditprepare: function () {
        var node = this;
        var $kind = $("#fp-window-kind");
        if (node.property && Number(node.delta) > 0) $kind.val("delta");
        else if (Number(node.count) > 0) $kind.val("count");
        else $kind.val("throttle");
        var syncKind = function () {
          var k = $kind.val();
          $(".fp-win-expr").toggle(k !== "delta");
          $(".fp-win-dur").toggle(k === "throttle");
          $(".fp-win-cnt").toggle(k === "count" || k === "delta");
          $(".fp-win-only-cnt").toggle(k === "count");
          $(".fp-win-delta").toggle(k === "delta");
        };
        $kind.on("change", syncKind);
        syncKind();
      },
      oneditsave: function () {
        var k = $("#fp-window-kind").val();
        if (k === "throttle") {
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

    // 四、数据转发输出
    RED.nodes.registerType("output.kafka", {
      category: "数据转发输出",
      color: "#c4b5fd",
      defaults: {
        name: { value: "" },
        brokers: { value: "" },
        topic: { value: "iot.telemetry.cleaned", required: true },
        keyTemplate: { value: "{{deviceId}}" },
        envelope: { value: true }
      },
      inputs: 1,
      outputs: 2,
      icon: "font-awesome/fa-exchange",
      paletteLabel: "发送到 Kafka",
      align: "right",
      label: function () { return this.name || ("Kafka · " + (this.topic || "未设Topic")); },
      outputLabels: ["投递成功 (success)", "投递失败 (fail)"],
      oneditprepare: function () {
        renderChips($("#fp-kafka-chips"), $("#node-input-keyTemplate"), "template");
      }
    });

    RED.nodes.registerType("output.mqtt", {
      category: "数据转发输出",
      color: "#a5b4fc",
      defaults: {
        name: { value: "" },
        brokers: { value: "" },
        topic: { value: "iot/cleaned/{{productId}}/{{deviceId}}", required: true },
        qos: { value: 1 },
        retained: { value: false },
        username: { value: "" },
        password: { value: "" },
        envelope: { value: true }
      },
      inputs: 1,
      outputs: 2,
      icon: "font-awesome/fa-share-alt",
      paletteLabel: "发送到 MQTT",
      align: "right",
      label: function () { return this.name || ("MQTT · " + (this.topic || "未设Topic")); },
      outputLabels: ["发布成功 (success)", "发布失败 (fail)"],
      oneditprepare: function () {
        renderChips($("#fp-mqtt-chips"), $("#node-input-topic"), "template");
      }
    });

    RED.nodes.registerType("output.http", {
      category: "数据转发输出",
      color: "#ddd6fe",
      defaults: {
        name: { value: "" },
        method: { value: "POST" },
        url: { value: "", required: true },
        headersJson: { value: "{}" },
        envelope: { value: true }
      },
      inputs: 1,
      outputs: 2,
      icon: "font-awesome/fa-globe",
      paletteLabel: "发送到 HTTP",
      align: "right",
      label: function () { return this.name || ("HTTP " + (this.method || "POST")); },
      outputLabels: ["推送成功 (success)", "推送失败 (fail)"]
    });
  };
})();
