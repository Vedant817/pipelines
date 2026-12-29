/*
 * Copyright 2026 The Kubeflow Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import { afterEach, describe, expect, it, vi } from 'vitest';
import { getAuthorizeFn } from './auth.js';

describe('getAuthorizeFn', () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it('resolves a mixed-case configured identity header (Node lowercases incoming names)', async () => {
    const fetchMock = vi.fn(async () => new Response('{}', { status: 200 }));
    vi.stubGlobal('fetch', fetchMock);

    const authorize = getAuthorizeFn(
      {
        enabled: true,
        kubeflowUserIdHeader: 'X-Custom-User-Header',
        kubeflowUserIdPrefix: 'accounts.google.com:',
      },
      { apiServerAddress: 'http://apiserver.test' },
    );

    const req = {
      headers: { 'x-custom-user-header': 'accounts.google.com:tenant@example.com' },
    } as any;
    const result = await authorize(
      { resources: 'pipelines' as any, verb: 'create' as any, namespace: 'ns1' },
      req,
    );

    expect(result).toBeUndefined();
    expect(fetchMock).toHaveBeenCalledTimes(1);
    const init = (fetchMock.mock.calls[0] as any)[1];
    expect(JSON.stringify(init.headers)).toContain('tenant@example.com');
  });
});
