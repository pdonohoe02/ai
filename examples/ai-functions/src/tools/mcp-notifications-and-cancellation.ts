import { createServer } from 'node:http';
import { createMCPClient, MCPClientError } from '@ai-sdk/mcp';
import { parseJSON } from '@ai-sdk/provider-utils';
import { run } from '../lib/run';
import { print } from '../lib/print';

run(async () => {
  let slowStreamClosedByServer = false;

  const server = createServer((request, response) => {
    const chunks: Buffer[] = [];
    request.on('data', chunk => {
      chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
    });

    request.on('end', () => {
      void (async () => {
        const bodyText = Buffer.concat(chunks).toString('utf8');
        const message = (await parseJSON({ text: bodyText })) as {
          id?: string | number;
          method?: string;
          params?: { name?: string };
        };

        if (message.method === 'server/discover') {
          response.writeHead(200, { 'content-type': 'application/json' });
          response.end(
            JSON.stringify({
              jsonrpc: '2.0',
              id: message.id,
              result: {
                resultType: 'result',
                supportedVersions: ['2026-07-28'],
                capabilities: { tools: {} },
                _meta: {
                  'io.modelcontextprotocol/serverInfo': {
                    name: 'example-mcp-server',
                    version: '1.0.0',
                  },
                },
              },
            }),
          );
          return;
        }

        if (
          message.method === 'tools/call' &&
          message.params?.name === 'notify-demo'
        ) {
          response.writeHead(200, { 'content-type': 'text/event-stream' });

          const notification = {
            jsonrpc: '2.0',
            method: 'notifications/message',
            params: {
              level: 'info',
              data: 'Processing request...',
            },
          };
          response.write(
            `event: message\ndata: ${JSON.stringify(notification)}\n\n`,
          );

          const result = {
            jsonrpc: '2.0',
            id: message.id,
            result: {
              resultType: 'result',
              content: [{ type: 'text', text: 'Completed notify-demo' }],
            },
          };
          response.write(`event: message\ndata: ${JSON.stringify(result)}\n\n`);
          response.end();
          return;
        }

        if (
          message.method === 'tools/call' &&
          message.params?.name === 'slow-demo'
        ) {
          response.writeHead(200, { 'content-type': 'text/event-stream' });
          response.flushHeaders();
          response.write(': keep-alive\n\n');

          response.on('close', () => {
            slowStreamClosedByServer = true;
          });
          return;
        }

        response.writeHead(404);
        response.end();
      })().catch(error => {
        response.writeHead(500);
        response.end(String(error));
      });
    });
  });

  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });

  const address = server.address();
  if (address == null || typeof address === 'string') {
    throw new Error('Failed to start the example MCP server');
  }

  const client = await createMCPClient({
    transport: {
      type: 'http',
      url: `http://127.0.0.1:${address.port}/mcp`,
    },
  });

  try {
    // 1. Receive an in-band notification during an SSE tool call
    const receivedNotifications: Array<{ method: string; params?: unknown }> =
      [];
    const unsubscribe = client.onNotification(notification => {
      receivedNotifications.push({
        method: notification.method,
        params: notification.params,
      });
    });

    const toolResult = await client.callTool({ name: 'notify-demo' });
    unsubscribe();

    print('Received notifications:', receivedNotifications);
    print('Tool result:', toolResult);

    // 2. Cancel an in-flight SSE request with AbortController
    const abortController = new AbortController();
    const abortTimer = setTimeout(() => {
      abortController.abort(new Error('Cancelled by caller'));
    }, 50);

    try {
      await client.callTool({
        name: 'slow-demo',
        options: { signal: abortController.signal },
      });
      throw new Error('Expected slow-demo tool call to be aborted');
    } catch (error) {
      if (MCPClientError.isInstance(error)) {
        // Give the local HTTP server a tick to observe the closed SSE stream
        await new Promise(resolve => setTimeout(resolve, 25));
        print('Cancellation outcome:', {
          message: error.message,
          cause:
            error.cause instanceof Error
              ? error.cause.message
              : String(error.cause),
          serverObservedStreamClose: slowStreamClosedByServer,
        });
      } else {
        throw error;
      }
    } finally {
      clearTimeout(abortTimer);
    }
  } finally {
    await client.close();
    server.closeAllConnections();
    await new Promise<void>((resolve, reject) => {
      server.close(error => {
        if (error) {
          reject(error);
        } else {
          resolve();
        }
      });
    });
  }
});
