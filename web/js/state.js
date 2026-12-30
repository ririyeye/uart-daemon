const TAIL = 262144;
const HISTORY_PAGE = 200;
const LOG_WINDOW = 5000;
const PREF = "uart-daemon-prefs-v1";

const deviceSel = document.getElementById("device");
let preferredDevice = "";
let lastPortKey = "";
let knownPorts = [];
let frameKey = "";
let portsRequest = 0;
let statusRequest = 0;
let portBusy = false;
const draftFrames = new Map();
const baudInput = document.getElementById("baud");
const baudCombo = document.getElementById("baud-combo");
const baudToggle = document.getElementById("baud-toggle");
const baudMenu = document.getElementById("baud-menu");
const bitsSel = document.getElementById("bits");
const paritySel = document.getElementById("parity");
const stopSel = document.getElementById("stop");
const flowSel = document.getElementById("flow");
const dtrBox = document.getElementById("dtr");
const rtsBox = document.getElementById("rts");
const sessionSel = document.getElementById("session");
const portBtn = document.getElementById("port");
const refreshBtn = document.getElementById("refresh");
const showTxBox = document.getElementById("show-tx");
const clearBtn = document.getElementById("clear");
const downloadBtn = document.getElementById("download");
const eolSel = document.getElementById("eol");
const lineInput = document.getElementById("line");
const sendBtn = document.getElementById("send");
const statusText = document.getElementById("status-text");
const counters = document.getElementById("counters");
const note = document.getElementById("note");
const dot = document.getElementById("dot");
const activePortsEl = document.getElementById("active-ports");
const emptyEl = document.getElementById("empty");
const toastEl = document.getElementById("toast");
const termEl = document.getElementById("term");
const logEl = document.getElementById("log-view");
const hexEl = document.getElementById("hex-view");
const pageFirstBtn = document.getElementById("page-first");
const pageBackBtn = document.getElementById("page-back");
const pagePrevBtn = document.getElementById("page-prev");
const pageNextBtn = document.getElementById("page-next");
const pageFwdBtn = document.getElementById("page-fwd");
const pageLastBtn = document.getElementById("page-last");
const pageGoBtn = document.getElementById("page-go");
const pageInfo = document.getElementById("page-info");
const pageSizeSel = document.getElementById("page-size");
const pageJumpInput = document.getElementById("page-jump");
const pageSizeField = document.getElementById("page-size-field");
const pageJumpField = document.getElementById("page-jump-field");

const state = {
  socket: null,
  socketGen: 0,
  connected: false,
  booted: false,
  target: { t: "subscribe_latest" },
  requestId: 0,
  awaitingBacklog: true,
  generation: 0,
  scope: "",
  viewDevice: "",
  liveSessionId: null,
  viewedId: null,
  viewed: null,
  historyLines: [],
  historyHasMore: false,
  logHasMore: false,
  pinned: false,
  paused: false,
  lineBudget: LOG_WINDOW,
  chunkBudget: TAIL * 4,
  chunkBytes: 0,
  renderGen: 0,
  showMarker: false,
  loadingHistory: false,
  pageMode: false,
  pageHasOlder: false,
  pageHasNewer: false,
  pageTotal: 0,
  pageOlder: 0,
  pageSize: HISTORY_PAGE,
  rendering: false,
  renderedChunkId: 0,
  activeSessions: [],
  error: "",
  chunks: [],
  lines: [],
  lastChunkId: 0,
  lastLineId: 0,
  baseOffset: 0,
  truncated: false,
  clearedBefore: null,
  mode: "terminal",
  showTx: false,
};

const term = new Terminal({
  cursorBlink: true,
  fontFamily: 'ui-monospace, "Sarasa Mono SC", "Noto Sans Mono", monospace',
  fontSize: 14,
  scrollback: 10000,
  convertEol: true,
  theme: {
    background: "#0e1116",
    foreground: "#e7eef7",
    cursor: "#3ddc97",
    selectionBackground: "#2a4060",
  },
});
const fit = new FitAddon.FitAddon();
term.loadAddon(fit);
term.open(termEl);
