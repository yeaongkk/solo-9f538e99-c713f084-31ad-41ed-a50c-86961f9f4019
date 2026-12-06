// 首页：一键填充自测场景参数
(function () {
  "use strict";

  // 几何常量与服务端 /api/archive 一致（默认归档：片 64KiB、条带 128KiB）。
  var K = 65536;
  var S = 2 * K;

  var PRESETS = {
    // 跨条带：start=64KiB（条带0 data1 起点），end=3*128KiB+64KiB
    // 覆盖 条带0/data1、条带1 两片、条带2 两片、条带3/data0，共 6 个数据片
    cross: {
      start: String(K), end: String(3 * S + K), time_limit: "5", max_reads: "12",
      delay_ref: "", delay_ms: "0", corrupt_ref: "", stitch_fault: ""
    },
    // 片内截取：起止点都落在片内（且落在 4KiB 分块内部），仍跨 4 条带 6 个数据片，
    // 首尾只拷贝片内子段：start=条带0 data1 内 +1234，end=条带3 data0 末尾前 -777
    intra: {
      start: String(K + 1234), end: String(3 * S + K - 777),
      time_limit: "5", max_reads: "12",
      delay_ref: "", delay_ms: "0", corrupt_ref: "", stitch_fault: ""
    },
    // 坏片重建：仅取条带5 的 data0（64KiB），损坏该片 -> 需补读 data1+parity
    rebuild: {
      start: String(5 * S), end: String(5 * S + K), time_limit: "10", max_reads: "4",
      delay_ref: "", delay_ms: "0", corrupt_ref: "5:data0", stitch_fault: ""
    },
    // 错拼拦截：跨条带 6 片全部正常验过，但组装时交换前两个拼接位的片来源，
    // 位置终验必须判不符 -> failed，下载 409
    stitch: {
      start: String(K), end: String(3 * S + K), time_limit: "5", max_reads: "12",
      delay_ref: "", delay_ms: "0", corrupt_ref: "", stitch_fault: "swap"
    },
    // 限额失败：同样坏片，但上限只有 2（原片1 + 修复读1 后额度耗尽）
    quota: {
      start: String(5 * S), end: String(5 * S + K), time_limit: "10", max_reads: "2",
      delay_ref: "", delay_ms: "0", corrupt_ref: "5:data0", stitch_fault: ""
    },
    // 超时 + 迟到片：条带7 data0 延迟 2s，时限 1s
    late: {
      start: String(7 * S), end: String(7 * S + K), time_limit: "1", max_reads: "4",
      delay_ref: "7:data0", delay_ms: "2000", corrupt_ref: "", stitch_fault: ""
    }
  };

  function setValue(id, value) {
    var el = document.getElementById(id);
    if (el && value !== undefined && value !== null) el.value = value;
  }

  document.addEventListener("click", function (ev) {
    var btn = ev.target.closest("[data-preset]");
    if (!btn) return;
    var preset = PRESETS[btn.getAttribute("data-preset")];
    if (!preset) return;
    Object.keys(preset).forEach(function (key) { setValue(key, preset[key]); });
    var form = document.getElementById("retrieve-form");
    if (form) {
      form.scrollIntoView({ behavior: "smooth", block: "start" });
    }
  });
})();
