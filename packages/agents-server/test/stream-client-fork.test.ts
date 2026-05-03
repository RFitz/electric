import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { DurableStreamTestServer } from '@durable-streams/server'

import { StreamClient } from '../src/stream-client'

describe(`StreamClient.fork`, () => {
  let dsServer: DurableStreamTestServer | null = null
  let client: StreamClient

  beforeAll(async () => {
    dsServer = new DurableStreamTestServer({
      port: 0,
      longPollTimeout: 500,
      webhooks: true,
    })
    const baseUrl = await dsServer.start()
    client = new StreamClient(baseUrl)
  })

  afterAll(async () => {
    await dsServer?.stop()
  })

  it(`forks JSON streams so JSON appends to the fork are accepted`, async () => {
    await client.create(`/source-json`, {
      contentType: `application/json`,
      body: `[]`,
    })

    await client.fork(`/fork-json`, `/source-json`)

    await expect(
      client.append(`/fork-json`, JSON.stringify({ type: `reconcile` }))
    ).resolves.toEqual({ offset: expect.any(String) })
  })

  it(`preserves source history when reading the fork`, async () => {
    const sourceEvent = {
      type: `message_received`,
      key: `msg-in-original`,
      headers: { operation: `insert` },
      value: { payload: { text: `original message` } },
    }
    await client.create(`/source-history`, {
      contentType: `application/json`,
      body: JSON.stringify([sourceEvent]),
    })

    await client.fork(`/fork-history`, `/source-history`)

    await expect(client.readJson(`/fork-history`)).resolves.toMatchObject([
      sourceEvent,
    ])
  })

  it(`forks at a mid-history offset so only events up to that point are visible`, async () => {
    const eventA = {
      type: `msg`,
      key: `a`,
      headers: { operation: `insert` },
      value: { text: `first` },
    }
    const eventB = {
      type: `msg`,
      key: `b`,
      headers: { operation: `insert` },
      value: { text: `second` },
    }
    await client.create(`/source-offset`, {
      contentType: `application/json`,
      body: `[]`,
    })
    const { offset: offsetAfterA } = await client.append(
      `/source-offset`,
      JSON.stringify(eventA)
    )
    await client.append(`/source-offset`, JSON.stringify(eventB))

    await client.fork(`/fork-at-offset`, `/source-offset`, {
      offset: offsetAfterA,
    })

    const contents = await client.readJson(`/fork-at-offset`)
    expect(contents).toHaveLength(1)
    expect(contents[0]).toMatchObject(eventA)
  })

  it(`fork at offset accepts new appends after the fork point`, async () => {
    await client.create(`/source-append-after`, {
      contentType: `application/json`,
      body: `[]`,
    })
    const { offset: midOffset } = await client.append(
      `/source-append-after`,
      JSON.stringify({
        type: `msg`,
        key: `pre`,
        headers: { operation: `insert` },
        value: {},
      })
    )
    await client.append(
      `/source-append-after`,
      JSON.stringify({
        type: `msg`,
        key: `post`,
        headers: { operation: `insert` },
        value: {},
      })
    )

    await client.fork(`/fork-append-after`, `/source-append-after`, {
      offset: midOffset,
    })

    const newEvent = {
      type: `msg`,
      key: `new`,
      headers: { operation: `insert` },
      value: { text: `new` },
    }
    await expect(
      client.append(`/fork-append-after`, JSON.stringify(newEvent))
    ).resolves.toEqual({ offset: expect.any(String) })

    const contents = await client.readJson(`/fork-append-after`)
    expect(contents).toHaveLength(2)
    expect(contents[1]).toMatchObject(newEvent)
  })
})
