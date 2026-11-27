import { logger } from "@pipecat-ai/client-js";
import {
  ProtobufFrameSerializer,
  WebSocketTransport,
} from "@pipecat-ai/websocket-transport";
import { afterEach, expect, test, vi } from "vitest";

import { Frame } from "../../../transports/websocket-transport/src/generated/proto/frames";
import { createFakeMediaManager } from "../helpers/fakeMediaManager";
import { buildSpyCallbacks, wireTransport } from "../helpers/observeTransport";

const url = "ws://example.test/ws";
const serializer = new ProtobufFrameSerializer();

function gate() {
  let open!: () => void;
  const promise = new Promise<void>((resolve) => {
    open = resolve;
  });
  return { open, promise };
}

function audioBlob(sample: number) {
  const bytes = serializer.serializeAudio(
    Int16Array.of(sample).buffer,
    24000,
    1
  );
  return new Blob([Uint8Array.from(bytes)]);
}

function interruptionBlob() {
  const bytes = Frame.toBinary(
    Frame.create({ frame: { oneofKind: "interruption", interruption: {} } })
  );
  return new Blob([Uint8Array.from(bytes)]);
}

function delayedAudioBlob(sample: number) {
  const audio = audioBlob(sample);
  const started = gate();
  const release = gate();
  const read = audio.arrayBuffer.bind(audio);
  vi.spyOn(audio, "arrayBuffer").mockImplementation(async () => {
    started.open();
    await release.promise;
    return read();
  });
  return { audio, started: started.promise, release: release.open };
}

function setup() {
  const manager = createFakeMediaManager();
  const transport = new WebSocketTransport({
    mediaManager: manager as never,
    serializer,
  });
  wireTransport(transport, buildSpyCallbacks().callbacks);
  const socket = transport.initializeWebsocket(url);
  return { manager, transport, socket };
}

function nextTask() {
  return new Promise<void>((resolve) => setTimeout(resolve, 0));
}

afterEach(() => vi.restoreAllMocks());

test("decodes audio, interruption and fresh audio in receive order", async () => {
  const { manager, socket } = setup();
  const actions: Array<number | "interruption"> = [];
  const audio = delayedAudioBlob(1);
  manager.bufferBotAudio = vi.fn((samples: Int16Array) => {
    actions.push(samples[0]);
  });
  manager.interruptBotAudio = vi.fn(async () => {
    actions.push("interruption");
  });

  socket.emit("message", audio.audio);
  await audio.started;
  socket.emit("message", interruptionBlob());
  socket.emit("message", audioBlob(2));
  await nextTask();
  audio.release();

  await vi.waitFor(() => expect(actions).toHaveLength(3));
  expect(actions).toEqual([1, "interruption", 2]);
});

test("continues handling audio after a decode rejects", async () => {
  const { manager, socket } = setup();
  const logError = vi.spyOn(logger, "error").mockImplementation(() => {});

  socket.emit("message", "invalid protobuf frame");
  socket.emit("message", audioBlob(1));

  await vi.waitFor(() =>
    expect(manager.bufferBotAudio).toHaveBeenCalledWith(Int16Array.of(1))
  );
  expect(logError).toHaveBeenCalledOnce();
});

test("waits for an asynchronous media manager to finish clearing audio", async () => {
  const { manager, socket } = setup();
  const clearing = gate();
  const cleared = gate();
  const playback: number[] = [];
  manager.bufferBotAudio = vi.fn((samples: Int16Array) => {
    playback.push(samples[0]);
  });
  manager.interruptBotAudio = vi.fn(async () => {
    clearing.open();
    await cleared.promise;
    playback.length = 0;
  });

  socket.emit("message", audioBlob(1));
  socket.emit("message", interruptionBlob());
  socket.emit("message", audioBlob(2));
  await clearing.promise;
  await nextTask();
  expect(playback).toEqual([1]);
  cleared.open();

  await vi.waitFor(() => expect(playback).toEqual([2]));
});

test.each(["disconnect", "replacement", "reopen"] as const)(
  "drops pending audio from before socket %s",
  async (lifecycle) => {
    const { manager, transport, socket } = setup();
    const audio = delayedAudioBlob(1);
    socket.emit("message", audio.audio);
    await audio.started;
    socket.emit("message", audioBlob(2));

    let current = socket;
    if (lifecycle === "reopen") {
      socket.emit("close", 1000);
      socket.emit("message", audioBlob(3));
      socket.emit("open");
    } else {
      if (lifecycle === "disconnect") {
        await transport._disconnect();
        socket.emit("open");
      }
      current = transport.initializeWebsocket(url);
    }

    current.emit("message", audioBlob(4));
    await vi.waitFor(() =>
      expect(manager.bufferBotAudio).toHaveBeenCalledWith(Int16Array.of(4))
    );
    audio.release();
    await nextTask();
    expect(manager.bufferBotAudio).toHaveBeenCalledOnce();
  }
);
