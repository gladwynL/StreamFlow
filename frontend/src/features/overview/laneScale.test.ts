import { laneScale } from './laneScale';

describe('laneScale', () => {
  it('keeps small lags small and grows in 1-2-5 steps', () => {
    expect(laneScale([])).toBe(1_000);
    expect(laneScale([0, 4, 1_000])).toBe(1_000);
    expect(laneScale([1_001])).toBe(2_000);
    expect(laneScale([4_000, 12])).toBe(5_000);
    expect(laneScale([120_000])).toBe(200_000);
  });
});
