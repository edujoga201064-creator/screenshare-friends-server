/**
 * ScreenShare Friends — Servidor de Sinalização
 * -----------------------------------------------
 * Este servidor NÃO transmite vídeo/áudio. Ele apenas:
 *  - cria/gerencia salas (código + lista de participantes)
 *  - repassa mensagens de sinalização WebRTC (offer/answer/ICE candidates)
 *    entre os participantes de uma mesma sala
 *
 * Toda a mídia (tela/áudio) trafega depois diretamente entre os apps
 * (peer-to-peer), ou via TURN quando a rede exige. Por isso este servidor
 * pode ser muito leve: poucos KB de RAM por sala, sem processamento de vídeo.
 *
 * Como rodar localmente:
 *   node server.js
 *
 * Variáveis de ambiente:
 *   PORT=8080            (porta do servidor)
 */

const { WebSocketServer } = require('ws');
const http = require('http');
const crypto = require('crypto');

const PORT = process.env.PORT || 8080;

// --- Estado em memória -------------------------------------------------
// rooms: Map<codigoSala, { clients: Map<clientId, ws>, users: Map<clientId, nome> }>
const rooms = new Map();

function gerarCodigoSala() {
  // Código de 6 caracteres, sem letras ambíguas (0/O, 1/I), fácil de ditar
  // mas ainda com ~900 milhões de combinações — difícil de adivinhar.
  const alfabeto = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let codigo;
  do {
    codigo = Array.from({ length: 6 }, () =>
      alfabeto[crypto.randomInt(alfabeto.length)]
    ).join('');
  } while (rooms.has(codigo));
  return codigo;
}

function enviar(ws, obj) {
  if (ws.readyState === ws.OPEN) {
    ws.send(JSON.stringify(obj));
  }
}

function listaParticipantes(sala) {
  return Array.from(sala.users.entries()).map(([id, nome]) => ({ id, nome }));
}

function broadcast(sala, obj, excetoId = null) {
  for (const [id, client] of sala.clients) {
    if (id !== excetoId) enviar(client, obj);
  }
}

// --- Servidor HTTP (apenas para health-check) ---------------------------
const httpServer = http.createServer((req, res) => {
  if (req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ status: 'ok', salasAtivas: rooms.size }));
    return;
  }
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('ScreenShare Friends - Servidor de Sinalização ativo.');
});

const wss = new WebSocketServer({ server: httpServer });

wss.on('connection', (ws) => {
  let clientId = crypto.randomUUID();
  let codigoSalaAtual = null;
  let nomeUsuario = null;

  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return enviar(ws, { tipo: 'erro', mensagem: 'JSON inválido' });
    }

    switch (msg.tipo) {
      // ---------------------------------------------------------------
      case 'criar-sala': {
        const codigo = gerarCodigoSala();
        nomeUsuario = (msg.nome || 'Convidado').slice(0, 32);
        rooms.set(codigo, {
          clients: new Map([[clientId, ws]]),
          users: new Map([[clientId, nomeUsuario]]),
        });
        codigoSalaAtual = codigo;
        enviar(ws, {
          tipo: 'sala-criada',
          codigoSala: codigo,
          seuId: clientId,
          participantes: listaParticipantes(rooms.get(codigo)),
        });
        break;
      }

      // ---------------------------------------------------------------
      case 'entrar-sala': {
        const codigo = (msg.codigoSala || '').toUpperCase().trim();
        const sala = rooms.get(codigo);
        nomeUsuario = (msg.nome || 'Convidado').slice(0, 32);

        if (!sala) {
          enviar(ws, { tipo: 'erro', mensagem: 'Sala não encontrada. Verifique o código.' });
          return;
        }

        sala.clients.set(clientId, ws);
        sala.users.set(clientId, nomeUsuario);
        codigoSalaAtual = codigo;

        // Avisa o novo cliente sobre quem já está na sala
        enviar(ws, {
          tipo: 'entrou-na-sala',
          codigoSala: codigo,
          seuId: clientId,
          participantes: listaParticipantes(sala),
        });

        // Avisa os demais que alguém novo chegou (para iniciarem a conexão WebRTC)
        broadcast(sala, {
          tipo: 'participante-entrou',
          id: clientId,
          nome: nomeUsuario,
        }, clientId);
        break;
      }

      // ---------------------------------------------------------------
      // Repasse de sinalização WebRTC (offer, answer, ice-candidate) —
      // o servidor não entende o conteúdo, apenas encaminha para o
      // destinatário certo dentro da mesma sala.
      case 'sinal-webrtc': {
        const sala = rooms.get(codigoSalaAtual);
        if (!sala) return;
        const destino = sala.clients.get(msg.paraId);
        if (destino) {
          enviar(destino, {
            tipo: 'sinal-webrtc',
            deId: clientId,
            dados: msg.dados,
          });
        }
        break;
      }

      // ---------------------------------------------------------------
      case 'iniciar-transmissao': {
        const sala = rooms.get(codigoSalaAtual);
        if (!sala) return;
        broadcast(sala, {
          tipo: 'participante-transmitindo',
          id: clientId,
          transmitindo: true,
          infoTransmissao: msg.infoTransmissao || {},
        }, clientId);
        break;
      }

      case 'parar-transmissao': {
        const sala = rooms.get(codigoSalaAtual);
        if (!sala) return;
        broadcast(sala, {
          tipo: 'participante-transmitindo',
          id: clientId,
          transmitindo: false,
        }, clientId);
        break;
      }

      case 'sair-sala': {
        removerDeSala();
        break;
      }

      default:
        enviar(ws, { tipo: 'erro', mensagem: `Tipo de mensagem desconhecido: ${msg.tipo}` });
    }
  });

  function removerDeSala() {
    if (!codigoSalaAtual) return;
    const sala = rooms.get(codigoSalaAtual);
    if (!sala) return;

    sala.clients.delete(clientId);
    sala.users.delete(clientId);

    broadcast(sala, { tipo: 'participante-saiu', id: clientId });

    if (sala.clients.size === 0) {
      rooms.delete(codigoSalaAtual);
    }
    codigoSalaAtual = null;
  }

  ws.on('close', removerDeSala);
  ws.on('error', removerDeSala);
});

// Ping periódico para detectar e limpar conexões mortas (quedas de internet)
const intervaloPing = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) return ws.terminate();
    ws.isAlive = false;
    ws.ping();
  });
}, 30000);

wss.on('close', () => clearInterval(intervaloPing));

httpServer.listen(PORT, () => {
  console.log(`[ScreenShare Friends] Servidor de sinalização rodando na porta ${PORT}`);
  console.log(`Health check: http://localhost:${PORT}/health`);
});
