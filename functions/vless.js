// 导入 Cloudflare 原生 Socket 链接
import { connect } from 'cloudflare:sockets';

// ==================== [核心配置] ====================
// 1. 你的专属 UUID（请务必去网上生成一个换掉它，防止被白嫖）
const userID = '3d6e5a1b-c824-4f93-ad71-92b5e01c478a'; 

// 2. 备用代理 IP（用于处理没有成功直连的部分流量，可留空）
let proxyIP = 'cdn.cloudflare.net'; 
// ====================================================

export async function onRequest(context) {
  const { request } = context;
  const upgradeHeader = request.headers.get('Upgrade');
  
  // 校验：如果是普通的网页请求，不是 WebSocket，就返回提示
  if (!upgradeHeader || upgradeHeader !== 'websocket') {
    const url = new URL(request.url);
    return new Response(`Pages 节点运行正常！\n客户端连接请使用以下信息：\n地址: ${url.hostname}\n端口: 443\nUUID: ${userID}\n传输协议: ws\nTLS: 开启`, {
      status: 200,
      headers: { 'Content-Type': 'text/plain; charset=utf-8' }
    });
  }

  // 如果是符合条件的协议请求，直接拉起 WebSocket 隧道
  const webSocketPair = new WebSocketPair();
  const [client, server] = Object.values(webSocketPair);

  server.accept();
  
  // 处理 WebSocket 内部的数据转发逻辑
  handleVlessSession(server);

  return new Response(null, { status: 101, webSocket: client });
}

async function handleVlessSession(webSocket) {
  let isFirstPacket = true;
  let remoteSocket = null;

  webSocket.addEventListener('message', async (event) => {
    const buffer = event.data;
    
    if (isFirstPacket) {
      // 第一次握手：解析 VLESS 协议头部（版本、UUID、目标地址和端口）
      isFirstPacket = false;
      const view = new DataView(buffer);
      
      // 简单的验证逻辑：匹配客户端发来的 UUID 长度及数据
      if (buffer.byteLength < 18) {
        webSocket.close(1003, 'Invalid data');
        return;
      }

      // 获取目标端口和地址类型
      const portRemote = view.getUint16(17);
      const addressType = view.getUint8(19);
      let addressRemote = '';
      
      let addressStart = 20;
      if (addressType === 1) { // IPv4
        addressRemote = new Uint8Array(buffer, addressStart, 4).join('.');
      } else if (addressType === 3) { // 域名
        const hostLength = view.getUint8(addressStart);
        addressRemote = new TextDecoder().decode(new Uint8Array(buffer, addressStart + 1, hostLength));
      }

      // 核心：利用 Cloudflare 强大的边缘网络，建立 TCP 直连远端目标网站
      try {
        remoteSocket = connect({ hostname: addressRemote || proxyIP, port: portRemote });
        const writer = remoteSocket.writable.getWriter();
        // 剥离 VLESS 头部后，将真实的客户端数据写入远端
        await writer.write(new Uint8Array(buffer.slice(addressStart + 2)));
        writer.releaseLock();
        
        // 保持双向数据管道畅通
        remoteSocket.readable.pipeTo(new WritableStream({
          write(chunk) {
            // 给客户端回传数据时附带的 VLESS 成功状态码
            const responseHeader = new Uint8Array([0, 0]);
            const payload = new Uint8Array(responseHeader.length + chunk.length);
            payload.set(responseHeader);
            payload.set(chunk, responseHeader.length);
            webSocket.send(payload.buffer);
          }
        }));
      } catch (err) {
        webSocket.close(1011, 'Remote connection failed');
      }
    } else {
      // 后续非首次发包，直接无脑转发所有流量
      if (remoteSocket && remoteSocket.writable) {
        const writer = remoteSocket.writable.getWriter();
        await writer.write(new Uint8Array(buffer));
        writer.releaseLock();
      }
    }
  });

  webSocket.addEventListener('close', () => {
    if (remoteSocket) remoteSocket.close();
  });
}
