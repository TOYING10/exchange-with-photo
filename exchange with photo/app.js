import { initializeApp } from "https://www.gstatic.com/firebasejs/10.14.1/firebase-app.js";
import {
  getFirestore,
  doc,
  getDoc,
  setDoc,
  updateDoc,
  addDoc,
  collection,
  query,
  orderBy,
  onSnapshot,
  serverTimestamp,
  runTransaction,
  writeBatch,
} from "https://www.gstatic.com/firebasejs/10.14.1/firebase-firestore.js";
import {
  getStorage,
  ref as storageRef,
  uploadBytes,
  getDownloadURL,
} from "https://www.gstatic.com/firebasejs/10.14.1/firebase-storage.js";
import {
  getAuth,
  signInAnonymously,
} from "https://www.gstatic.com/firebasejs/10.14.1/firebase-auth.js";
import { firebaseConfig } from "./firebase-config.js";

const app = initializeApp(firebaseConfig);
const db = getFirestore(app);
const storage = getStorage(app);
const auth = getAuth(app);

// ============ 状态 ============
const state = {
  roomId: null,
  role: null, // 'user1' | 'user2'
  roundNo: 1,
  peerOnline: false,
  messages: [],
  pendingFile: null,
  unsubRoom: null,
  unsubMessages: null,
};

// ============ DOM ============
const $ = (id) => document.getElementById(id);
const homeView = $("home-view");
const chatView = $("chat-view");
const msgList = $("message-list");
const homeError = $("home-error");
const inputRoomId = $("input-room-id");
const inputText = $("input-text");
const fileImage = $("file-image");
const imagePreview = $("image-preview");
const imagePreviewMask = $("image-preview-mask");
const roundTip = $("round-tip");
const roomIdDisplay = $("room-id-display");
const myRoleTag = $("my-role");
const peerStatus = $("peer-status");
const toastEl = $("toast");

// ============ 工具 ============
function showError(msg) {
  homeError.textContent = msg;
  homeError.hidden = false;
}

function clearError() {
  homeError.hidden = true;
}

let toastTimer = null;
function toast(msg) {
  toastEl.textContent = msg;
  toastEl.hidden = false;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => (toastEl.hidden = true), 1800);
}

function generateRoomId() {
  return String(Math.floor(100000 + Math.random() * 900000));
}

function fileExt(file) {
  const t = file.type.split("/")[1] || "jpg";
  return t === "jpeg" ? "jpg" : t;
}

function rolesByMe(role) {
  return role === "user1" ? "user1" : "user2";
}

function peerRole(role) {
  return role === "user1" ? "user2" : "user1";
}

function saveSession(roomId, role) {
  localStorage.setItem("chat_session", JSON.stringify({ roomId, role }));
}

function loadSession() {
  try {
    return JSON.parse(localStorage.getItem("chat_session") || "null");
  } catch {
    return null;
  }
}

function clearSession() {
  localStorage.removeItem("chat_session");
}

function showHome() {
  chatView.hidden = true;
  homeView.hidden = false;
  inputRoomId.value = "";
  clearError();
}

function showChat() {
  homeView.hidden = true;
  chatView.hidden = false;
  roomIdDisplay.textContent = state.roomId;
  myRoleTag.textContent = state.role === "user1" ? "你是用户1" : "你是用户2";
}

// ============ 房间逻辑 ============
async function createRoom() {
  for (let i = 0; i < 10; i++) {
    const id = generateRoomId();
    const ref = doc(db, "rooms", id);
    try {
      await runTransaction(db, async (tx) => {
        const snap = await tx.get(ref);
        if (snap.exists()) throw new Error("__exists");
        tx.set(ref, {
          userCount: 1,
          roundNo: 1,
          user1Online: true,
          user2Online: false,
          createdAt: serverTimestamp(),
        });
      });
      state.roomId = id;
      state.role = "user1";
      saveSession(id, "user1");
      enterChat();
      return;
    } catch (e) {
      if (e.message === "__exists") continue;
      throw e;
    }
  }
  showError("创建房间失败，请重试");
}

async function joinRoom(id) {
  const ref = doc(db, "rooms", id);
  let assignedRole = null;
  try {
    await runTransaction(db, async (tx) => {
      const snap = await tx.get(ref);
      if (!snap.exists()) throw new Error("__notfound");
      const data = snap.data();
      // 已存在的会话尝试重连
      const session = loadSession();
      if (session && session.roomId === id) {
        assignedRole = session.role;
        tx.update(ref, { [`${session.role}Online`]: true });
        return;
      }
      if (data.userCount >= 2) throw new Error("__full");
      assignedRole = "user2";
      tx.update(ref, { userCount: 2, user2Online: true });
    });
  } catch (e) {
    if (e.message === "__notfound") return showError("房间不存在");
    if (e.message === "__full") return showError("房间已满");
    console.error(e);
    return showError("加入房间失败：" + e.message);
  }
  state.roomId = id;
  state.role = assignedRole;
  saveSession(id, assignedRole);
  enterChat();
}

// ============ 进入聊天 ============
function enterChat() {
  showChat();
  attachRoomListener();
  attachMessagesListener();
}

function detachListeners() {
  state.unsubRoom?.();
  state.unsubMessages?.();
  state.unsubRoom = null;
  state.unsubMessages = null;
}

function attachRoomListener() {
  const ref = doc(db, "rooms", state.roomId);
  state.unsubRoom = onSnapshot(ref, (snap) => {
    if (!snap.exists()) {
      toast("房间已被关闭");
      handleLeave(true);
      return;
    }
    const data = snap.data();
    state.roundNo = data.roundNo || 1;
    const peer = peerRole(state.role);
    const peerOnline = !!data[`${peer}Online`];
    state.peerOnline = peerOnline;
    if (data.userCount < 2) {
      peerStatus.textContent = "等待对方加入…";
      peerStatus.className = "peer-status";
    } else if (peerOnline) {
      peerStatus.textContent = "对方在线";
      peerStatus.className = "peer-status online";
    } else {
      peerStatus.textContent = "对方已离线";
      peerStatus.className = "peer-status offline";
    }
    updateRoundTip();
  });
}

function attachMessagesListener() {
  const colRef = collection(db, "rooms", state.roomId, "messages");
  const q = query(colRef, orderBy("createdAt", "asc"));
  state.unsubMessages = onSnapshot(q, (snap) => {
    state.messages = snap.docs.map((d) => ({ id: d.id, ...d.data() }));
    renderMessages();
    updateRoundTip();
    maybeUnlockRound();
  });
}

// ============ 渲染 ============
function renderMessages() {
  msgList.innerHTML = "";
  for (const m of state.messages) {
    msgList.appendChild(renderBubble(m));
  }
  msgList.scrollTop = msgList.scrollHeight;
}

function renderBubble(m) {
  const row = document.createElement("div");
  const mine = m.sender === state.role;
  row.className = "bubble-row " + (mine ? "me" : "peer");

  const bubble = document.createElement("div");
  bubble.className = "bubble";

  if (m.msgType === "text") {
    bubble.textContent = m.content || "";
  } else if (m.msgType === "image") {
    const visible = mine || m.isUnlock;
    if (visible) {
      bubble.classList.add("image");
      const img = document.createElement("img");
      img.src = m.content;
      img.loading = "lazy";
      bubble.appendChild(img);
    } else {
      bubble.classList.add("locked");
      bubble.innerHTML =
        '<span class="lock-icon">🔒</span><span>对方已发图，请发送图片解锁查看</span>';
    }
  }

  row.appendChild(bubble);
  return row;
}

function updateRoundTip() {
  const round = state.roundNo;
  const imagesThisRound = state.messages.filter(
    (m) => m.msgType === "image" && m.roundNo === round,
  );
  const myImg = imagesThisRound.find((m) => m.sender === state.role);
  const peerImg = imagesThisRound.find((m) => m.sender !== state.role);

  if (peerImg && !myImg) {
    roundTip.textContent = "对方已发图，请发送图片解锁查看";
    roundTip.hidden = false;
  } else if (myImg && !peerImg) {
    roundTip.textContent = "已发送图片，等待对方发图后自动解锁";
    roundTip.hidden = false;
  } else {
    roundTip.hidden = true;
  }
}

// ============ 发送文字 ============
async function sendText() {
  const text = inputText.value.trim();
  if (!text) return;
  inputText.value = "";
  inputText.style.height = "auto";
  try {
    await addDoc(collection(db, "rooms", state.roomId, "messages"), {
      sender: state.role,
      msgType: "text",
      content: text,
      roundNo: 0,
      isUnlock: true,
      createdAt: serverTimestamp(),
    });
  } catch (e) {
    console.error(e);
    toast("文字发送失败");
  }
}

// ============ 发送图片 ============
function pickImage() {
  fileImage.value = "";
  fileImage.click();
}

function onFileSelected() {
  const file = fileImage.files?.[0];
  if (!file) return;
  if (!file.type.startsWith("image/")) return toast("请选择图片文件");
  if (file.size > 8 * 1024 * 1024) return toast("图片不能超过 8MB");

  // 检查本轮是否已发
  const haveSent = state.messages.some(
    (m) =>
      m.msgType === "image" &&
      m.roundNo === state.roundNo &&
      m.sender === state.role,
  );
  if (haveSent) {
    toast("本轮你已发送过图片，等对方发图后将自动解锁");
    return;
  }

  state.pendingFile = file;
  imagePreview.src = URL.createObjectURL(file);
  imagePreviewMask.hidden = false;
}

function cancelImage() {
  if (imagePreview.src) URL.revokeObjectURL(imagePreview.src);
  state.pendingFile = null;
  imagePreviewMask.hidden = true;
}

async function confirmImage() {
  const file = state.pendingFile;
  if (!file) return;

  // 二次校验
  const haveSent = state.messages.some(
    (m) =>
      m.msgType === "image" &&
      m.roundNo === state.roundNo &&
      m.sender === state.role,
  );
  if (haveSent) {
    toast("本轮你已发送过图片");
    cancelImage();
    return;
  }

  imagePreviewMask.hidden = true;
  toast("图片上传中…");

  try {
    const fileId = `${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;
    const path = `rooms/${state.roomId}/images/${fileId}.${fileExt(file)}`;
    const ref = storageRef(storage, path);
    await uploadBytes(ref, file);
    const url = await getDownloadURL(ref);

    await addDoc(collection(db, "rooms", state.roomId, "messages"), {
      sender: state.role,
      msgType: "image",
      content: url,
      roundNo: state.roundNo,
      isUnlock: false,
      createdAt: serverTimestamp(),
    });
  } catch (e) {
    console.error(e);
    toast("图片发送失败：" + e.message);
  } finally {
    state.pendingFile = null;
  }
}

// ============ 解锁判定 ============
async function maybeUnlockRound() {
  const round = state.roundNo;
  const imgs = state.messages.filter(
    (m) => m.msgType === "image" && m.roundNo === round,
  );
  const senders = new Set(imgs.map((m) => m.sender));
  if (senders.size < 2) return;
  const locked = imgs.filter((m) => !m.isUnlock);
  if (locked.length === 0) return;

  try {
    const batch = writeBatch(db);
    for (const m of locked) {
      batch.update(
        doc(db, "rooms", state.roomId, "messages", m.id),
        { isUnlock: true },
      );
    }
    batch.update(doc(db, "rooms", state.roomId), { roundNo: round + 1 });
    await batch.commit();
  } catch (e) {
    // 双方可能并发触发，失败可忽略
    console.warn("解锁更新失败（可忽略）：", e.message);
  }
}

// ============ 退出 ============
async function leaveRoom() {
  if (!confirm("确认退出房间？")) return;
  await handleLeave(false);
}

async function handleLeave(roomGone) {
  detachListeners();
  if (!roomGone && state.roomId && state.role) {
    try {
      await updateDoc(doc(db, "rooms", state.roomId), {
        [`${state.role}Online`]: false,
      });
    } catch (e) {
      console.warn("更新离线状态失败：", e.message);
    }
  }
  clearSession();
  state.roomId = null;
  state.role = null;
  state.messages = [];
  msgList.innerHTML = "";
  showHome();
}

async function setMyOnline(online) {
  if (!state.roomId || !state.role) return;
  try {
    await updateDoc(doc(db, "rooms", state.roomId), {
      [`${state.role}Online`]: online,
    });
  } catch (e) {
    console.warn(e);
  }
}

// ============ 启动 ============
async function bootstrap() {
  try {
    await signInAnonymously(auth);
  } catch (e) {
    console.error(e);
    showError("匿名登录失败：" + e.message);
    return;
  }
  // 自动重连
  const session = loadSession();
  if (session?.roomId && session?.role) {
    const ref = doc(db, "rooms", session.roomId);
    const snap = await getDoc(ref);
    if (snap.exists()) {
      state.roomId = session.roomId;
      state.role = session.role;
      await setMyOnline(true);
      enterChat();
      return;
    }
    clearSession();
  }
  showHome();
}

// ============ 事件绑定 ============
$("btn-create").addEventListener("click", () => {
  clearError();
  createRoom();
});

$("btn-join").addEventListener("click", () => {
  clearError();
  const id = inputRoomId.value.trim();
  if (!/^\d{6}$/.test(id)) return showError("房间号必须是 6 位数字");
  joinRoom(id);
});

$("btn-leave").addEventListener("click", leaveRoom);
$("btn-send-text").addEventListener("click", sendText);
$("btn-pick-image").addEventListener("click", pickImage);
fileImage.addEventListener("change", onFileSelected);
$("btn-cancel-image").addEventListener("click", cancelImage);
$("btn-confirm-image").addEventListener("click", confirmImage);

inputText.addEventListener("input", () => {
  inputText.style.height = "auto";
  inputText.style.height = Math.min(inputText.scrollHeight, 120) + "px";
});

inputText.addEventListener("keydown", (e) => {
  if (e.key === "Enter" && !e.shiftKey) {
    e.preventDefault();
    sendText();
  }
});

window.addEventListener("beforeunload", () => {
  if (state.roomId && state.role) {
    // 同步发送下线请求（best-effort）
    navigator.sendBeacon?.("/__noop__"); // 占位，避免被优化掉
    setMyOnline(false);
  }
});

document.addEventListener("visibilitychange", () => {
  if (!state.roomId || !state.role) return;
  setMyOnline(document.visibilityState === "visible");
});

bootstrap();
