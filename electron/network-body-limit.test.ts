// @vitest-environment node
import http from 'node:http';
import type { AddressInfo } from 'node:net';
import { describe, expect, it } from 'vitest';
import { networkFetch } from './network';

// T-558: an oversized model request fails fast with a clear error instead of
// being pushed at the tunnel; a normal small body still goes out unchanged.
describe('networkFetch request body limits', () => {
    it('rejects an oversized body before any request is sent', async () => {
        let hits = 0;
        const server = http.createServer((_req, res) => {
            hits++;
            res.end('ok');
        });
        await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
        const url = `http://127.0.0.1:${(server.address() as AddressInfo).port}/v1/chat/completions`;
        try {
            const big = 'x'.repeat(24 * 1024 * 1024 + 1);
            await expect(networkFetch(url, { method: 'POST', body: big })).rejects.toThrow(/Request too large/);
            expect(hits).toBe(0);
        } finally {
            server.closeAllConnections();
            server.close();
        }
    });

    it('leaves a small body alone (still Content-Length, not chunked)', async () => {
        let received = '';
        let contentLength: string | undefined;
        const server = http.createServer((req, res) => {
            contentLength = req.headers['content-length'];
            req.on('data', chunk => {
                received += chunk;
            });
            req.on('end', () => res.end('ok'));
        });
        await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
        const url = `http://127.0.0.1:${(server.address() as AddressInfo).port}/v1/chat/completions`;
        try {
            const res = await networkFetch(url, { method: 'POST', body: '{"a":1}' });
            expect(await res.text()).toBe('ok');
            expect(received).toBe('{"a":1}');
            expect(contentLength).toBe('7');
        } finally {
            server.closeAllConnections();
            server.close();
        }
    });
});
