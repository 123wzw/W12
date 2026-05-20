class RemoteDesktopHost {
  constructor() {
    this.ws = null;
    this.roomId = null;
    this.mediaStream = null;
    this.peerConnections = new Map();
    this.rtpSenders = new Map();
    this.dataChannels = new Map();
    this.fileTransfers = new Map();
    this.viewers = new Set();
    this.isSharing = false;
    this.keyFrameThrottlers = new Map();
    this.activeFileTransfers = new Map();

    this.iceServers = {
      iceServers: [
        { urls: 'stun:stun.l.google.com:19302' },
        { urls: 'stun:stun1.l.google.com:19302' }
      ]
    };

    this.initElements();
    this.bindEvents();
  }

  initElements() {
    this.roomIdInput = document.getElementById('roomId');
    this.createBtn = document.getElementById('createBtn');
    this.stopBtn = document.getElementById('stopBtn');
    this.statusEl = document.getElementById('status');
    this.roomIdDisplay = document.getElementById('roomIdDisplay');
    this.displayRoomIdEl = document.getElementById('displayRoomId');
    this.previewEl = document.getElementById('preview');
    this.previewVideo = document.getElementById('previewVideo');
    this.viewerListEl = document.getElementById('viewerList');
    this.viewersEl = document.getElementById('viewers');
    this.fileTransferSection = document.getElementById('fileTransferSection');
    this.dropZone = document.getElementById('dropZone');
    this.fileInput = document.getElementById('fileInput');
    this.transferList = document.getElementById('transferList');
  }

  bindEvents() {
    this.createBtn.addEventListener('click', () => this.startSharing());
    this.stopBtn.addEventListener('click', () => this.stopSharing());

    this.dropZone.addEventListener('click', () => this.fileInput.click());
    this.fileInput.addEventListener('change', (e) => this.handleFileSelect(e));

    this.dropZone.addEventListener('dragover', (e) => {
      e.preventDefault();
      this.dropZone.classList.add('drag-over');
    });

    this.dropZone.addEventListener('dragleave', () => {
      this.dropZone.classList.remove('drag-over');
    });

    this.dropZone.addEventListener('drop', (e) => {
      e.preventDefault();
      this.dropZone.classList.remove('drag-over');
      if (e.dataTransfer.files.length > 0) {
        this.sendFiles(e.dataTransfer.files);
      }
    });
  }

  showStatus(message, type = 'info') {
    this.statusEl.textContent = message;
    this.statusEl.className = `status ${type}`;
    this.statusEl.style.display = 'block';
  }

  hideStatus() {
    this.statusEl.style.display = 'none';
  }

  generateRoomId() {
    return Math.random().toString(36).substring(2, 8).toUpperCase();
  }

  async startSharing() {
    try {
      this.showStatus('正在获取屏幕权限...', 'info');
      this.mediaStream = await navigator.mediaDevices.getDisplayMedia({
        video: {
          cursor: 'always',
          displaySurface: 'monitor'
        },
        audio: false
      });

      this.mediaStream.getVideoTracks()[0].addEventListener('ended', () => {
        this.stopSharing();
      });

      this.previewVideo.srcObject = this.mediaStream;
      this.previewEl.style.display = 'block';

      const roomId = this.roomIdInput.value.trim() || this.generateRoomId();
      this.roomId = roomId;

      this.connectSignaling();
    } catch (e) {
      console.error('获取屏幕失败:', e);
      this.showStatus('获取屏幕权限失败: ' + e.message, 'error');
    }
  }

  connectSignaling() {
    const protocol = location.protocol === 'https:' ? 'wss:' : 'ws:';
    const wsUrl = `${protocol}//${location.host}`;
    this.ws = new WebSocket(wsUrl);

    this.ws.onopen = () => {
      this.showStatus('正在创建房间...', 'info');
      this.send({ type: 'create-room', roomId: this.roomId });
    };

    this.ws.onmessage = (event) => {
      const data = JSON.parse(event.data);
      this.handleSignalingMessage(data);
    };

    this.ws.onerror = (e) => {
      console.error('WebSocket 错误:', e);
      this.showStatus('连接服务器失败', 'error');
    };

    this.ws.onclose = () => {
      if (this.isSharing) {
        this.showStatus('与服务器断开连接', 'error');
      }
    };
  }

  handleSignalingMessage(data) {
    switch (data.type) {
      case 'room-created':
        this.onRoomCreated();
        break;
      case 'error':
        this.showStatus(data.message, 'error');
        break;
      case 'viewer-joined':
        this.onViewerJoined(data.viewerId);
        break;
      case 'viewer-disconnected':
        this.onViewerDisconnected(data.viewerId);
        break;
      case 'offer':
        this.handleOffer(data.viewerId, data.sdp);
        break;
      case 'ice-candidate':
        this.handleIceCandidate(data.viewerId, data.candidate);
        break;
      case 'input-event':
        this.handleInputEvent(data.event);
        break;
      case 'pli-request':
        this.handlePliRequest(data.viewerId);
        break;
    }
  }

  onRoomCreated() {
    this.isSharing = true;
    this.displayRoomIdEl.textContent = this.roomId;
    this.roomIdDisplay.style.display = 'block';
    this.viewerListEl.style.display = 'block';
    this.fileTransferSection.style.display = 'block';
    this.createBtn.style.display = 'none';
    this.stopBtn.style.display = 'block';
    this.roomIdInput.disabled = true;
    this.showStatus('房间创建成功！分享房间 ID 给控制端', 'success');
  }

  onViewerJoined(viewerId) {
    this.viewers.add(viewerId);
    this.updateViewerList();
    this.createPeerConnection(viewerId);
    this.showStatus(`控制端 ${viewerId} 已连接`, 'success');
  }

  onViewerDisconnected(viewerId) {
    this.viewers.delete(viewerId);
    if (this.peerConnections.has(viewerId)) {
      this.peerConnections.get(viewerId).close();
      this.peerConnections.delete(viewerId);
    }
    this.rtpSenders.delete(viewerId);
    this.keyFrameThrottlers.delete(viewerId);
    this.dataChannels.delete(viewerId);
    this.fileTransfers.delete(viewerId);
    this.updateViewerList();
    this.showStatus(`控制端 ${viewerId} 已断开`, 'info');
  }

  setupDataChannel(viewerId, channel) {
    this.dataChannels.set(viewerId, channel);

    const fileTransfer = new FileTransfer(channel, {
      onProgress: (fileId, progress) => {
        this.updateTransferProgress(fileId, progress);
      },
      onComplete: (fileId, info) => {
        this.updateTransferStatus(fileId, '完成', false);
        this.showStatus(`文件 ${info.fileName} 传输完成`, 'success');
      },
      onError: (fileId, error) => {
        this.updateTransferStatus(fileId, `错误: ${error}`, false);
      },
      onReceive: (fileInfo) => {
        this.addTransferItem(fileInfo.fileId, fileInfo.fileName, fileInfo.fileSize, '接收中', true);
        fileTransfer.acceptFile(fileInfo.fileId);
      }
    });

    this.fileTransfers.set(viewerId, fileTransfer);
  }

  handleFileSelect(e) {
    if (e.target.files.length > 0) {
      this.sendFiles(e.target.files);
    }
    e.target.value = '';
  }

  async sendFiles(files) {
    if (this.viewers.size === 0) {
      this.showStatus('暂无控制端连接，无法发送文件', 'error');
      return;
    }

    for (const file of files) {
      for (const viewerId of this.viewers) {
        const fileTransfer = this.fileTransfers.get(viewerId);
        if (fileTransfer && fileTransfer.dataChannel.readyState === 'open') {
          const transferId = viewerId + '_' + Date.now();
          this.addTransferItem(transferId, file.name, file.size, '发送中', false);

          try {
            await fileTransfer.sendFile(file, (progress) => {
              this.updateTransferProgress(transferId, progress);
            });
          } catch (e) {
            this.updateTransferStatus(transferId, `失败: ${e.message}`, false);
          }
        }
      }
    }
  }

  addTransferItem(transferId, fileName, fileSize, status, isReceiving) {
    const item = document.createElement('div');
    item.className = 'transfer-item';
    item.id = 'transfer_' + transferId;

    const sizeStr = this.formatFileSize(fileSize);

    item.innerHTML = `
      <div class="transfer-header">
        <span class="transfer-name" title="${fileName}">${fileName}</span>
        <span class="transfer-status">${status}</span>
      </div>
      <div class="progress-bar">
        <div class="progress-fill ${isReceiving ? 'receiving' : ''}" style="width: 0%"></div>
      </div>
      <div class="transfer-status" style="margin-top: 4px; font-size: 11px;">${sizeStr}</div>
    `;

    this.transferList.insertBefore(item, this.transferList.firstChild);
  }

  updateTransferProgress(transferId, progress) {
    const item = document.getElementById('transfer_' + transferId);
    if (item) {
      const progressFill = item.querySelector('.progress-fill');
      if (progressFill) {
        progressFill.style.width = progress.toFixed(1) + '%';
      }
      const statusEl = item.querySelector('.transfer-header .transfer-status');
      if (statusEl) {
        statusEl.textContent = progress.toFixed(1) + '%';
      }
    }
  }

  updateTransferStatus(transferId, status, isReceiving) {
    const item = document.getElementById('transfer_' + transferId);
    if (item) {
      const statusEl = item.querySelector('.transfer-header .transfer-status');
      if (statusEl) {
        statusEl.textContent = status;
      }
      const progressFill = item.querySelector('.progress-fill');
      if (progressFill && status === '完成') {
        progressFill.style.width = '100%';
      }
    }
  }

  formatFileSize(bytes) {
    if (bytes < 1024) return bytes + ' B';
    if (bytes < 1024 * 1024) return (bytes / 1024).toFixed(1) + ' KB';
    if (bytes < 1024 * 1024 * 1024) return (bytes / (1024 * 1024)).toFixed(1) + ' MB';
    return (bytes / (1024 * 1024 * 1024)).toFixed(1) + ' GB';
  }

  async handlePliRequest(viewerId) {
    const throttler = this.keyFrameThrottlers.get(viewerId);
    if (!throttler) return;

    const now = Date.now();
    if (now - throttler.lastRequest < throttler.minInterval) {
      return;
    }
    throttler.lastRequest = now;

    console.log(`收到关键帧请求 [${viewerId}]`);
    await this.generateKeyFrame(viewerId);

    this.send({
      type: 'pli-response',
      viewerId,
      timestamp: Date.now()
    });
  }

  async generateKeyFrame(viewerId) {
    const senders = this.rtpSenders.get(viewerId);
    if (!senders) return;

    for (const sender of senders) {
      if (sender.track && sender.track.kind === 'video') {
        try {
          if (typeof sender.generateKeyFrame === 'function') {
            await sender.generateKeyFrame();
            console.log(`已生成关键帧 [${viewerId}]`);
          } else {
            console.log(`浏览器不支持 generateKeyFrame API [${viewerId}]`);
            this.fallbackKeyFrame(viewerId);
          }
        } catch (e) {
          console.error(`生成关键帧失败 [${viewerId}]:`, e);
          this.fallbackKeyFrame(viewerId);
        }
      }
    }
  }

  fallbackKeyFrame(viewerId) {
    const pc = this.peerConnections.get(viewerId);
    if (!pc) return;

    const parameters = pc.getConfiguration();
    const senders = this.rtpSenders.get(viewerId);
    if (!senders) return;

    senders.forEach((sender) => {
      if (sender.track && sender.track.kind === 'video') {
        const params = sender.getParameters();
        if (params.encodings && params.encodings.length > 0) {
          params.encodings[0].networkPriority = 'high';
          sender.setParameters(params).catch(() => {});
        }
      }
    });
  }

  updateViewerList() {
    this.viewersEl.innerHTML = '';
    if (this.viewers.size === 0) {
      this.viewersEl.innerHTML = '<div class="viewer-item">暂无控制端连接</div>';
    } else {
      this.viewers.forEach((id) => {
        const div = document.createElement('div');
        div.className = 'viewer-item';
        div.textContent = id;
        this.viewersEl.appendChild(div);
      });
    }
  }

  async createPeerConnection(viewerId) {
    const pc = new RTCPeerConnection(this.iceServers);
    const senders = [];

    this.mediaStream.getTracks().forEach((track) => {
      const sender = pc.addTrack(track, this.mediaStream);
      senders.push(sender);
    });

    const dataChannel = pc.createDataChannel('file-transfer', {
      ordered: true,
      maxRetransmits: 3
    });

    this.setupDataChannel(viewerId, dataChannel);

    this.rtpSenders.set(viewerId, senders);
    this.keyFrameThrottlers.set(viewerId, { lastRequest: 0, minInterval: 1000 });

    pc.onicecandidate = (event) => {
      if (event.candidate) {
        this.send({
          type: 'ice-candidate-to-viewer',
          viewerId,
          candidate: event.candidate
        });
      }
    };

    pc.ondatachannel = (event) => {
      this.setupDataChannel(viewerId, event.channel);
    };

    pc.onconnectionstatechange = () => {
      console.log(`连接状态 [${viewerId}]:`, pc.connectionState);
      if (pc.connectionState === 'failed' || pc.connectionState === 'disconnected') {
        this.onViewerDisconnected(viewerId);
      }
    };

    this.peerConnections.set(viewerId, pc);

    try {
      const offer = await pc.createOffer();
      await pc.setLocalDescription(offer);
      this.send({
        type: 'offer-to-viewer',
        viewerId,
        sdp: offer
      });
    } catch (e) {
      console.error('创建 Offer 失败:', e);
    }
  }

  async handleOffer(viewerId, sdp) {
    const pc = this.peerConnections.get(viewerId);
    if (!pc) return;

    try {
      await pc.setRemoteDescription(new RTCSessionDescription(sdp));
      const answer = await pc.createAnswer();
      await pc.setLocalDescription(answer);
      this.send({
        type: 'answer-to-viewer',
        viewerId,
        sdp: answer
      });
    } catch (e) {
      console.error('处理 Offer 失败:', e);
    }
  }

  handleIceCandidate(viewerId, candidate) {
    const pc = this.peerConnections.get(viewerId);
    if (pc && candidate) {
      pc.addIceCandidate(new RTCIceCandidate(candidate)).catch((e) => {
        console.error('添加 ICE 候选失败:', e);
      });
    }
  }

  handleInputEvent(event) {
    console.log('收到输入事件:', event);
    const log = `[${new Date().toLocaleTimeString()}] ${event.type}`;
    this.showStatus(log, 'info');

    if (event.type === 'mousemove' || event.type === 'mousedown' || event.type === 'mouseup') {
      console.log(`鼠标位置: (${event.x}, ${event.y}) 按钮: ${event.button}`);
    } else if (event.type === 'keydown' || event.type === 'keyup') {
      console.log(`按键: ${event.key} (${event.code})`);
    } else if (event.type === 'wheel') {
      console.log(`滚轮: deltaX=${event.deltaX}, deltaY=${event.deltaY}`);
    }
  }

  stopSharing() {
    this.isSharing = false;

    if (this.mediaStream) {
      this.mediaStream.getTracks().forEach((track) => track.stop());
      this.mediaStream = null;
    }

    this.fileTransfers.forEach((ft) => ft.destroy());
    this.dataChannels.forEach((dc) => dc.close());
    this.peerConnections.forEach((pc) => pc.close());
    this.peerConnections.clear();
    this.rtpSenders.clear();
    this.keyFrameThrottlers.clear();
    this.dataChannels.clear();
    this.fileTransfers.clear();
    this.viewers.clear();

    if (this.ws) {
      this.ws.close();
      this.ws = null;
    }

    this.previewVideo.srcObject = null;
    this.previewEl.style.display = 'none';
    this.roomIdDisplay.style.display = 'none';
    this.viewerListEl.style.display = 'none';
    this.fileTransferSection.style.display = 'none';
    this.transferList.innerHTML = '';
    this.createBtn.style.display = 'block';
    this.stopBtn.style.display = 'none';
    this.roomIdInput.disabled = false;
    this.hideStatus();
  }

  send(data) {
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      this.ws.send(JSON.stringify(data));
    }
  }
}

document.addEventListener('DOMContentLoaded', () => {
  new RemoteDesktopHost();
});
