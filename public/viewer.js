class RemoteDesktopViewer {
  constructor() {
    this.ws = null;
    this.roomId = null;
    this.peerConnection = null;
    this.dataChannel = null;
    this.fileTransfer = null;
    this.isConnected = false;
    this.inputCaptureEnabled = false;

    this.iceServers = {
      iceServers: [
        { urls: 'stun:stun.l.google.com:19302' },
        { urls: 'stun:stun1.l.google.com:19302' }
      ]
    };

    this.lastPliRequest = 0;
    this.pliMinInterval = 500;
    this.statsMonitor = null;
    this.frameMonitor = null;
    this.lastFrameData = null;
    this.frozenFrames = 0;
    this.packetLossThreshold = 5;
    this.frozenFrameThreshold = 30;

    this.initElements();
    this.bindEvents();
  }

  initElements() {
    this.loginScreen = document.getElementById('loginScreen');
    this.mainContent = document.getElementById('mainContent');
    this.desktopScreen = document.getElementById('desktopScreen');
    this.roomIdInput = document.getElementById('roomId');
    this.joinBtn = document.getElementById('joinBtn');
    this.statusEl = document.getElementById('status');
    this.remoteVideo = document.getElementById('remoteVideo');
    this.disconnectBtn = document.getElementById('disconnectBtn');
    this.connectedRoomIdEl = document.getElementById('connectedRoomId');
    this.qualityDot = document.getElementById('qualityDot');
    this.qualityText = document.getElementById('qualityText');
    this.recoverBtn = document.getElementById('recoverBtn');
    this.statsOverlay = document.getElementById('statsOverlay');
    this.dropZone = document.getElementById('dropZone');
    this.fileInput = document.getElementById('fileInput');
    this.transferList = document.getElementById('transferList');
  }

  bindEvents() {
    this.joinBtn.addEventListener('click', () => this.joinRoom());
    this.roomIdInput.addEventListener('keypress', (e) => {
      if (e.key === 'Enter') this.joinRoom();
    });
    this.disconnectBtn.addEventListener('click', () => this.disconnect());
    this.recoverBtn.addEventListener('click', () => this.requestKeyFrame(true));

    document.addEventListener('keydown', (e) => {
      if (e.key === 'r' || e.key === 'R') {
        if (this.isConnected && !e.ctrlKey && !e.metaKey && !e.altKey) {
          this.requestKeyFrame(true);
        }
      }
    });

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

  joinRoom() {
    const roomId = this.roomIdInput.value.trim().toUpperCase();
    if (!roomId) {
      this.showStatus('请输入房间 ID', 'error');
      return;
    }

    this.roomId = roomId;
    this.connectSignaling();
  }

  connectSignaling() {
    const protocol = location.protocol === 'https:' ? 'wss:' : 'ws:';
    const wsUrl = `${protocol}//${location.host}`;
    this.ws = new WebSocket(wsUrl);

    this.ws.onopen = () => {
      this.showStatus('正在连接房间...', 'info');
      this.send({ type: 'join-room', roomId: this.roomId });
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
      if (this.isConnected) {
        this.showStatus('与服务器断开连接', 'error');
        this.backToLogin();
      }
    };
  }

  handleSignalingMessage(data) {
    switch (data.type) {
      case 'joined-room':
        this.onJoinedRoom();
        break;
      case 'error':
        this.showStatus(data.message, 'error');
        break;
      case 'host-disconnected':
        this.showStatus('被控端已断开连接', 'error');
        setTimeout(() => this.backToLogin(), 2000);
        break;
      case 'offer-to-viewer':
        this.handleOffer(data.sdp);
        break;
      case 'answer-to-host':
        this.handleAnswer(data.sdp);
        break;
      case 'ice-candidate-to-viewer':
        this.handleIceCandidate(data.candidate);
        break;
      case 'screen-config':
        this.handleScreenConfig(data.config);
        break;
      case 'pli-response':
        this.handlePliResponse(data);
        break;
    }
  }

  onJoinedRoom() {
    this.isConnected = true;
    this.loginScreen.style.display = 'none';
    this.mainContent.style.display = 'flex';
    this.connectedRoomIdEl.textContent = this.roomId;
    this.showStatus('已连接，等待视频流...', 'info');

    this.createPeerConnection();
    this.setupInputCapture();
    this.startQualityMonitoring();
  }

  createPeerConnection() {
    this.peerConnection = new RTCPeerConnection(this.iceServers);

    this.peerConnection.ontrack = (event) => {
      console.log('收到视频流');
      this.remoteVideo.srcObject = event.streams[0];
      this.showStatus('已连接！可以开始远程控制', 'success');
      setTimeout(() => this.hideStatus(), 2000);
      this.startFrameMonitoring();
    };

    this.peerConnection.ondatachannel = (event) => {
      this.setupDataChannel(event.channel);
    };

    this.peerConnection.onicecandidate = (event) => {
      if (event.candidate) {
        this.send({
          type: 'ice-candidate',
          candidate: event.candidate
        });
      }
    };

    this.peerConnection.onconnectionstatechange = () => {
      console.log('连接状态:', this.peerConnection.connectionState);
      if (this.peerConnection.connectionState === 'failed') {
        this.showStatus('连接失败，请重试', 'error');
      } else if (this.peerConnection.connectionState === 'disconnected') {
        this.showStatus('连接已断开', 'error');
      } else if (this.peerConnection.connectionState === 'connected') {
        this.showStatus('P2P 连接已建立！', 'success');
        setTimeout(() => this.hideStatus(), 2000);
      }
    };
  }

  async handleOffer(sdp) {
    if (!this.peerConnection) return;

    try {
      await this.peerConnection.setRemoteDescription(new RTCSessionDescription(sdp));
      const answer = await this.peerConnection.createAnswer();
      await this.peerConnection.setLocalDescription(answer);
      this.send({
        type: 'answer',
        sdp: answer
      });
    } catch (e) {
      console.error('处理 Offer 失败:', e);
    }
  }

  async handleAnswer(sdp) {
    if (!this.peerConnection) return;
    try {
      await this.peerConnection.setRemoteDescription(new RTCSessionDescription(sdp));
    } catch (e) {
      console.error('处理 Answer 失败:', e);
    }
  }

  handleIceCandidate(candidate) {
    if (this.peerConnection && candidate) {
      this.peerConnection.addIceCandidate(new RTCIceCandidate(candidate)).catch((e) => {
        console.error('添加 ICE 候选失败:', e);
      });
    }
  }

  handleScreenConfig(config) {
    console.log('屏幕配置:', config);
  }

  setupInputCapture() {
    const video = this.remoteVideo;

    video.addEventListener('click', () => {
      this.inputCaptureEnabled = true;
      video.focus();
    });

    video.addEventListener('mousemove', (e) => {
      if (!this.inputCaptureEnabled) return;
      const rect = video.getBoundingClientRect();
      const scaleX = video.videoWidth / rect.width;
      const scaleY = video.videoHeight / rect.height;
      const x = Math.round((e.clientX - rect.left) * scaleX);
      const y = Math.round((e.clientY - rect.top) * scaleY);
      this.sendInputEvent({ type: 'mousemove', x, y });
    });

    video.addEventListener('mousedown', (e) => {
      if (!this.inputCaptureEnabled) return;
      const rect = video.getBoundingClientRect();
      const scaleX = video.videoWidth / rect.width;
      const scaleY = video.videoHeight / rect.height;
      const x = Math.round((e.clientX - rect.left) * scaleX);
      const y = Math.round((e.clientY - rect.top) * scaleY);
      this.sendInputEvent({ type: 'mousedown', x, y, button: e.button });
    });

    video.addEventListener('mouseup', (e) => {
      if (!this.inputCaptureEnabled) return;
      const rect = video.getBoundingClientRect();
      const scaleX = video.videoWidth / rect.width;
      const scaleY = video.videoHeight / rect.height;
      const x = Math.round((e.clientX - rect.left) * scaleX);
      const y = Math.round((e.clientY - rect.top) * scaleY);
      this.sendInputEvent({ type: 'mouseup', x, y, button: e.button });
    });

    video.addEventListener('wheel', (e) => {
      if (!this.inputCaptureEnabled) return;
      e.preventDefault();
      this.sendInputEvent({
        type: 'wheel',
        deltaX: e.deltaX,
        deltaY: e.deltaY,
        deltaMode: e.deltaMode
      });
    }, { passive: false });

    video.addEventListener('contextmenu', (e) => {
      e.preventDefault();
    });

    document.addEventListener('keydown', (e) => {
      if (!this.inputCaptureEnabled) return;
      e.preventDefault();
      this.sendInputEvent({
        type: 'keydown',
        key: e.key,
        code: e.code,
        altKey: e.altKey,
        ctrlKey: e.ctrlKey,
        shiftKey: e.shiftKey,
        metaKey: e.metaKey,
        repeat: e.repeat
      });
    });

    document.addEventListener('keyup', (e) => {
      if (!this.inputCaptureEnabled) return;
      e.preventDefault();
      this.sendInputEvent({
        type: 'keyup',
        key: e.key,
        code: e.code,
        altKey: e.altKey,
        ctrlKey: e.ctrlKey,
        shiftKey: e.shiftKey,
        metaKey: e.metaKey
      });
    });

    video.setAttribute('tabindex', '0');
    video.style.outline = 'none';
  }

  sendInputEvent(event) {
    this.send({
      type: 'input-event',
      event
    });
  }

  setupDataChannel(channel) {
    this.dataChannel = channel;

    this.fileTransfer = new FileTransfer(channel, {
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
        this.fileTransfer.acceptFile(fileInfo.fileId);
      }
    });
  }

  handleFileSelect(e) {
    if (e.target.files.length > 0) {
      this.sendFiles(e.target.files);
    }
    e.target.value = '';
  }

  async sendFiles(files) {
    if (!this.fileTransfer || this.dataChannel.readyState !== 'open') {
      this.showStatus('文件传输通道未就绪', 'error');
      return;
    }

    for (const file of files) {
      const transferId = Date.now() + '_' + Math.random().toString(36).substr(2, 5);
      this.addTransferItem(transferId, file.name, file.size, '发送中', false);

      try {
        await this.fileTransfer.sendFile(file, (progress) => {
          this.updateTransferProgress(transferId, progress);
        });
      } catch (e) {
        this.updateTransferStatus(transferId, `失败: ${e.message}`, false);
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

  disconnect() {
    this.inputCaptureEnabled = false;

    this.stopQualityMonitoring();
    this.stopFrameMonitoring();

    if (this.fileTransfer) {
      this.fileTransfer.destroy();
      this.fileTransfer = null;
    }
    if (this.dataChannel) {
      this.dataChannel.close();
      this.dataChannel = null;
    }

    if (this.peerConnection) {
      this.peerConnection.close();
      this.peerConnection = null;
    }

    if (this.ws) {
      this.ws.close();
      this.ws = null;
    }

    this.remoteVideo.srcObject = null;
    this.backToLogin();
  }

  startQualityMonitoring() {
    this.stopQualityMonitoring();
    this.statsMonitor = setInterval(() => this.checkConnectionQuality(), 1000);
  }

  stopQualityMonitoring() {
    if (this.statsMonitor) {
      clearInterval(this.statsMonitor);
      this.statsMonitor = null;
    }
  }

  async checkConnectionQuality() {
    if (!this.peerConnection) return;

    try {
      const stats = await this.peerConnection.getStats();
      let packetLoss = 0;
      let packetsReceived = 0;
      let bitrate = 0;
      let frameRate = 0;
      let freezeCount = 0;

      stats.forEach((report) => {
        if (report.type === 'inbound-rtp' && report.mediaType === 'video') {
          packetsReceived = report.packetsReceived || 0;
          packetLoss = report.packetsLost || 0;
          bitrate = report.bitrate || 0;
          frameRate = report.framesPerSecond || 0;
          freezeCount = report.freezeCount || 0;
        }
      });

      const lossRate = packetsReceived > 0 ? (packetLoss / packetsReceived) * 100 : 0;

      this.updateQualityIndicator(lossRate, frameRate, bitrate);

      if (lossRate > this.packetLossThreshold) {
        console.warn(`检测到高丢包率: ${lossRate.toFixed(2)}%`);
        this.requestKeyFrame();
      }

      if (freezeCount > 0) {
        console.warn(`检测到画面冻结: ${freezeCount} 次`);
      }

    } catch (e) {
      console.warn('获取连接统计失败:', e);
    }
  }

  updateQualityIndicator(lossRate, frameRate, bitrate) {
    const mbps = (bitrate / 1000000).toFixed(2);
    const fps = frameRate ? `${frameRate.toFixed(1)} FPS` : '';
    const rateText = mbps > 0 ? `${mbps} Mbps` : '';

    if (lossRate > 10) {
      this.qualityDot.className = 'quality-dot error';
      this.qualityText.textContent = `网络差 (丢包 ${lossRate.toFixed(1)}%)`;
    } else if (lossRate > 3) {
      this.qualityDot.className = 'quality-dot warning';
      this.qualityText.textContent = `网络波动 (丢包 ${lossRate.toFixed(1)}%)`;
    } else {
      this.qualityDot.className = 'quality-dot';
      this.qualityText.textContent = '连接正常';
    }

    if (fps || rateText) {
      this.statsOverlay.style.display = 'block';
      this.statsOverlay.textContent = `${fps} | ${rateText} | 丢包 ${lossRate.toFixed(1)}%`;
    }
  }

  startFrameMonitoring() {
    this.stopFrameMonitoring();
    this.frameMonitor = setInterval(() => this.checkVideoFrame(), 100);
  }

  stopFrameMonitoring() {
    if (this.frameMonitor) {
      clearInterval(this.frameMonitor);
      this.frameMonitor = null;
    }
    this.lastFrameData = null;
    this.frozenFrames = 0;
  }

  checkVideoFrame() {
    if (!this.remoteVideo || this.remoteVideo.readyState < 2) return;
    if (this.remoteVideo.videoWidth === 0 || this.remoteVideo.videoHeight === 0) return;

    try {
      const canvas = document.createElement('canvas');
      canvas.width = 32;
      canvas.height = 32;
      const ctx = canvas.getContext('2d');

      ctx.drawImage(this.remoteVideo, 0, 0, canvas.width, canvas.height);
      const imageData = ctx.getImageData(0, 0, canvas.width, canvas.height);
      const frameHash = this.calculateFrameHash(imageData.data);

      if (this.lastFrameData === frameHash) {
        this.frozenFrames++;
        if (this.frozenFrames >= this.frozenFrameThreshold) {
          console.warn('检测到画面持续冻结，请求关键帧');
          this.requestKeyFrame();
          this.frozenFrames = 0;
        }
      } else {
        this.frozenFrames = 0;
      }

      this.lastFrameData = frameHash;
    } catch (e) {
      console.warn('帧分析失败:', e);
    }
  }

  calculateFrameHash(data) {
    let hash = 0;
    for (let i = 0; i < data.length; i += 16) {
      hash = ((hash << 5) - hash + data[i]) | 0;
    }
    return hash;
  }

  requestKeyFrame(force = false) {
    const now = Date.now();
    if (!force && now - this.lastPliRequest < this.pliMinInterval) {
      return;
    }

    this.lastPliRequest = now;
    console.log('发送关键帧请求');

    if (this.peerConnection) {
      const receivers = this.peerConnection.getReceivers();
      for (const receiver of receivers) {
        if (receiver.track && receiver.track.kind === 'video') {
          try {
            if (typeof receiver.requestKeyFrame === 'function') {
              receiver.requestKeyFrame();
              console.log('已通过 RTCRtpReceiver.requestKeyFrame() 请求关键帧');
            }
          } catch (e) {
            console.warn('RTCRtpReceiver.requestKeyFrame() 失败:', e);
          }
        }
      }
    }

    this.send({
      type: 'pli-request',
      timestamp: now
    });

    if (force) {
      this.showStatus('正在请求关键帧恢复画面...', 'info');
      setTimeout(() => this.hideStatus(), 1500);
    }
  }

  handlePliResponse(data) {
    console.log('收到关键帧响应，延迟:', Date.now() - data.timestamp, 'ms');
    this.frozenFrames = 0;
  }

  backToLogin() {
    this.isConnected = false;
    this.mainContent.style.display = 'none';
    this.loginScreen.style.display = 'block';
    this.transferList.innerHTML = '';
    this.joinBtn.disabled = false;
  }

  send(data) {
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      this.ws.send(JSON.stringify(data));
    }
  }
}

document.addEventListener('DOMContentLoaded', () => {
  new RemoteDesktopViewer();
});
