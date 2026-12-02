import {
  type KairoContainerHandle,
  pullKairoImage,
  startKairoContainer,
} from './helpers/kairo-container.js';

let handle: KairoContainerHandle | undefined;

export async function setup(): Promise<void> {
  if (process.env.KAIRO_TEST_ENDPOINT) {
    return;
  }
  pullKairoImage();
  handle = await startKairoContainer();
  process.env.KAIRO_TEST_ENDPOINT = handle.endpoint;
}

export async function teardown(): Promise<void> {
  handle?.stop();
  handle = undefined;
}
