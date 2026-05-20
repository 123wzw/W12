class FileTransfer {
  constructor(dataChannel, options = {}) {
    this.dataChannel = dataChannel;
    this.chunkSize = options.chunkSize || 16384;
    this.maxRetries = options.maxRetries || 3;
    this.timeout = options.timeout || 30000;

    this.pendingTransfers = new Map();
    this.receiveBuffer = new Map();
    this.onProgress = options.onProgress || (() => {});
    this.onComplete = options.onComplete || (() => {});
    this.onError = options.onError || (() => {});
    this.onReceive = options.onReceive || (() => {});

    this.messageId = 0;
    this.setupDataChannel();
  }

  setupDataChannel() {
    this.dataChannel.binaryType = 'arraybuffer';

    this.dataChannel.onmessage = (event) => {
      if (typeof event.data === 'string') {
        this.handleControlMessage(JSON.parse(event.data));
      } else {
        this.handleDataMessage(event.data);
      }
    };

    this.dataChannel.onopen = () => {
      console.log('[FileTransfer] DataChannel 已就绪');
    };

    this.dataChannel.onclose = () => {
      console.log('[FileTransfer] DataChannel 已关闭');
      this.pendingTransfers.forEach((transfer) => {
        this.cleanupTransfer(transfer.id);
      });
    };

    this.dataChannel.onerror = (error) => {
      console.error('[FileTransfer] DataChannel 错误:', error);
    };
  }

  sendControl(type, payload) {
    const message = { type, ...payload };
    this.dataChannel.send(JSON.stringify(message));
  }

  async sendFile(file, onProgress) {
    return new Promise((resolve, reject) => {
      const fileId = this.generateId();
      const totalChunks = Math.ceil(file.size / this.chunkSize);

      const transfer = {
        id: fileId,
        file,
        totalChunks,
        sentChunks: 0,
        ackedChunks: 0,
        chunkStatus: new Array(totalChunks).fill(false),
        startTime: Date.now(),
        timeoutId: null,
        onProgress,
        resolve,
        reject
      };

      this.pendingTransfers.set(fileId, transfer);

      this.sendControl('file-offer', {
        fileId,
        fileName: file.name,
        fileSize: file.size,
        fileType: file.type,
        totalChunks,
        chunkSize: this.chunkSize
      });

      this.setTransferTimeout(transfer);
    });
  }

  handleControlMessage(message) {
    switch (message.type) {
      case 'file-offer':
        this.handleFileOffer(message);
        break;
      case 'file-accept':
        this.handleFileAccept(message);
        break;
      case 'file-reject':
        this.handleFileReject(message);
        break;
      case 'chunk-ack':
        this.handleChunkAck(message);
        break;
      case 'chunk-request':
        this.handleChunkRequest(message);
        break;
      case 'transfer-complete':
        this.handleTransferComplete(message);
        break;
      case 'transfer-error':
        this.handleTransferError(message);
        break;
      case 'pause-transfer':
        this.handlePauseTransfer(message);
        break;
      case 'resume-transfer':
        this.handleResumeTransfer(message);
        break;
      case 'cancel-transfer':
        this.handleCancelTransfer(message);
        break;
    }
  }

  handleFileOffer(message) {
    this.onReceive({
      fileId: message.fileId,
      fileName: message.fileName,
      fileSize: message.fileSize,
      fileType: message.fileType,
      totalChunks: message.totalChunks,
      chunkSize: message.chunkSize
    });

    this.receiveBuffer.set(message.fileId, {
      fileName: message.fileName,
      fileSize: message.fileSize,
      fileType: message.fileType,
      totalChunks: message.totalChunks,
      chunkSize: message.chunkSize,
      receivedChunks: 0,
      chunks: new Array(message.totalChunks).fill(null),
      startTime: Date.now()
    });
  }

  acceptFile(fileId) {
    this.sendControl('file-accept', { fileId });
  }

  rejectFile(fileId, reason = 'user-rejected') {
    this.sendControl('file-reject', { fileId, reason });
    this.receiveBuffer.delete(fileId);
  }

  handleFileAccept(message) {
    const transfer = this.pendingTransfers.get(message.fileId);
    if (!transfer) return;

    console.log(`[FileTransfer] 对方已接受文件，开始传输: ${message.fileId}`);
    this.sendNextChunks(transfer);
  }

  handleFileReject(message) {
    const transfer = this.pendingTransfers.get(message.fileId);
    if (!transfer) return;

    this.cleanupTransfer(message.fileId);
    transfer.reject(new Error(`文件被拒绝: ${message.reason}`));
    this.onError(message.fileId, message.reason);
  }

  async sendNextChunks(transfer) {
    const file = transfer.file;
    const chunkSize = this.chunkSize;

    for (let i = 0; i < transfer.totalChunks; i++) {
      if (transfer.chunkStatus[i]) continue;

      const start = i * chunkSize;
      const end = Math.min(start + chunkSize, file.size);
      const chunk = file.slice(start, end);
      const arrayBuffer = await chunk.arrayBuffer();

      const header = new DataView(new ArrayBuffer(8));
      header.setUint32(0, i, true);
      header.setUint32(4, arrayBuffer.byteLength, true);

      const combined = new Uint8Array(8 + arrayBuffer.byteLength);
      combined.set(new Uint8Array(header.buffer), 0);
      combined.set(new Uint8Array(arrayBuffer), 8);

      try {
        if (this.dataChannel.readyState === 'open') {
          this.dataChannel.send(combined.buffer);
          transfer.chunkStatus[i] = 'sent';
          transfer.sentChunks++;
          this.updateProgress(transfer);
        }
      } catch (e) {
        console.error(`发送分片 ${i} 失败:`, e);
        transfer.chunkStatus[i] = false;
      }

      await new Promise((resolve) => setTimeout(resolve, 0));
    }
  }

  handleDataMessage(data) {
    const view = new DataView(data);
    const chunkIndex = view.getUint32(0, true);
    const chunkLength = view.getUint32(4, true);
    const chunkData = new Uint8Array(data, 8, chunkLength);

    const fileId = this.findFileIdByChunk();
    if (!fileId) return;

    const receive = this.receiveBuffer.get(fileId);
    if (!receive) return;

    if (!receive.chunks[chunkIndex]) {
      receive.chunks[chunkIndex] = chunkData;
      receive.receivedChunks++;

      const progress = (receive.receivedChunks / receive.totalChunks) * 100;
      this.onProgress(fileId, progress, receive.receivedChunks, receive.totalChunks);

      this.sendControl('chunk-ack', {
        fileId,
        chunkIndex,
        received: receive.receivedChunks,
        total: receive.totalChunks
      });

      if (receive.receivedChunks === receive.totalChunks) {
        this.assembleFile(fileId, receive);
      }
    }
  }

  findFileIdByChunk() {
    for (const [fileId, receive] of this.receiveBuffer.entries()) {
      if (receive.receivedChunks < receive.totalChunks) {
        return fileId;
      }
    }
    return null;
  }

  handleChunkAck(message) {
    const transfer = this.pendingTransfers.get(message.fileId);
    if (!transfer) return;

    transfer.chunkStatus[message.chunkIndex] = true;
    transfer.ackedChunks++;

    this.updateProgress(transfer);
    this.clearTransferTimeout(transfer);
    this.setTransferTimeout(transfer);

    if (transfer.ackedChunks === transfer.totalChunks) {
      this.completeTransfer(transfer);
    } else if (this.dataChannel.bufferedAmount < this.chunkSize * 10) {
      this.sendNextChunks(transfer);
    }
  }

  updateProgress(transfer) {
    const progress = (transfer.ackedChunks / transfer.totalChunks) * 100;
    if (transfer.onProgress) {
      transfer.onProgress(progress, transfer.ackedChunks, transfer.totalChunks);
    }
    this.onProgress(transfer.id, progress, transfer.ackedChunks, transfer.totalChunks);
  }

  setTransferTimeout(transfer) {
    this.clearTransferTimeout(transfer);
    transfer.timeoutId = setTimeout(() => {
      this.retryMissingChunks(transfer);
    }, this.timeout);
  }

  clearTransferTimeout(transfer) {
    if (transfer.timeoutId) {
      clearTimeout(transfer.timeoutId);
      transfer.timeoutId = null;
    }
  }

  async retryMissingChunks(transfer) {
    let hasMissing = false;
    for (let i = 0; i < transfer.totalChunks; i++) {
      if (transfer.chunkStatus[i] !== true) {
        hasMissing = true;
        break;
      }
    }

    if (hasMissing) {
      console.log(`[FileTransfer] 超时重试丢失的分片: ${transfer.id}`);
      this.sendNextChunks(transfer);
      this.setTransferTimeout(transfer);
    }
  }

  async assembleFile(fileId, receive) {
    try {
      const totalSize = receive.fileSize;
      const buffer = new Uint8Array(totalSize);

      let offset = 0;
      for (let i = 0; i < receive.totalChunks; i++) {
        const chunk = receive.chunks[i];
        if (chunk) {
          buffer.set(chunk, offset);
          offset += chunk.length;
        }
      }

      const blob = new Blob([buffer], { type: receive.fileType || 'application/octet-stream' });

      const downloadUrl = URL.createObjectURL(blob);
      const a = document.createElement('a');
      a.href = downloadUrl;
      a.download = receive.fileName;
      document.body.appendChild(a);
      a.click();
      document.body.removeChild(a);
      URL.revokeObjectURL(downloadUrl);

      this.sendControl('transfer-complete', { fileId });
      this.receiveBuffer.delete(fileId);

      const duration = ((Date.now() - receive.startTime) / 1000).toFixed(1);
      console.log(`[FileTransfer] 接收完成: ${receive.fileName}, 耗时: ${duration}s`);

      this.onComplete(fileId, {
        fileName: receive.fileName,
        fileSize: receive.fileSize,
        duration
      });
    } catch (e) {
      console.error('[FileTransfer] 文件组装失败:', e);
      this.sendControl('transfer-error', { fileId, error: e.message });
      this.onError(fileId, e.message);
    }
  }

  handleTransferComplete(message) {
    const transfer = this.pendingTransfers.get(message.fileId);
    if (!transfer) return;

    const duration = ((Date.now() - transfer.startTime) / 1000).toFixed(1);
    console.log(`[FileTransfer] 传输完成: ${transfer.file.name}, 耗时: ${duration}s`);

    this.cleanupTransfer(message.fileId);
    transfer.resolve({
      fileName: transfer.file.name,
      fileSize: transfer.file.size,
      duration
    });
    this.onComplete(message.fileId, {
      fileName: transfer.file.name,
      fileSize: transfer.file.size,
      duration
    });
  }

  handleTransferError(message) {
    const transfer = this.pendingTransfers.get(message.fileId);
    if (!transfer) return;

    this.cleanupTransfer(message.fileId);
    transfer.reject(new Error(message.error));
    this.onError(message.fileId, message.error);
  }

  completeTransfer(transfer) {
    this.sendControl('transfer-complete', { fileId: transfer.id });
  }

  cleanupTransfer(fileId) {
    const transfer = this.pendingTransfers.get(fileId);
    if (transfer) {
      this.clearTransferTimeout(transfer);
      this.pendingTransfers.delete(fileId);
    }
  }

  handleChunkRequest(message) {
    const transfer = this.pendingTransfers.get(message.fileId);
    if (!transfer) return;

    const chunkIndex = message.chunkIndex;
    if (chunkIndex >= 0 && chunkIndex < transfer.totalChunks) {
      transfer.chunkStatus[chunkIndex] = false;
      this.sendNextChunks(transfer);
    }
  }

  handlePauseTransfer(message) {
    const transfer = this.pendingTransfers.get(message.fileId);
    if (transfer) {
      this.clearTransferTimeout(transfer);
    }
  }

  handleResumeTransfer(message) {
    const transfer = this.pendingTransfers.get(message.fileId);
    if (transfer) {
      this.sendNextChunks(transfer);
      this.setTransferTimeout(transfer);
    }
  }

  handleCancelTransfer(message) {
    const transfer = this.pendingTransfers.get(message.fileId);
    if (transfer) {
      this.cleanupTransfer(message.fileId);
      transfer.reject(new Error('传输被取消'));
    }
    this.receiveBuffer.delete(message.fileId);
  }

  pauseTransfer(fileId) {
    this.sendControl('pause-transfer', { fileId });
    const transfer = this.pendingTransfers.get(fileId);
    if (transfer) {
      this.clearTransferTimeout(transfer);
    }
  }

  resumeTransfer(fileId) {
    this.sendControl('resume-transfer', { fileId });
    const transfer = this.pendingTransfers.get(fileId);
    if (transfer) {
      this.sendNextChunks(transfer);
      this.setTransferTimeout(transfer);
    }
  }

  cancelTransfer(fileId) {
    this.sendControl('cancel-transfer', { fileId });
    const transfer = this.pendingTransfers.get(fileId);
    if (transfer) {
      this.cleanupTransfer(fileId);
      transfer.reject(new Error('传输被取消'));
    }
    this.receiveBuffer.delete(fileId);
  }

  generateId() {
    return 'file_' + Date.now() + '_' + (++this.messageId);
  }

  destroy() {
    this.pendingTransfers.forEach((transfer) => {
      this.cleanupTransfer(transfer.id);
    });
    this.receiveBuffer.clear();
  }
}
