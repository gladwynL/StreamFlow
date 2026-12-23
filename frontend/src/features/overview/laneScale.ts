const STEPS = [1_000, 2_000, 5_000];

/**
 * Full scale of the partition lanes: the next 1-2-5 step at or above the largest lag, and never below 1,000, so a
 * handful of in-flight records reads as nearly empty instead of filling the lane.
 */
export function laneScale(lags: number[]): number {
  const largest = Math.max(0, ...lags);
  for (let decade = 1; ; decade *= 10) {
    const step = STEPS.find((s) => s * decade >= largest);
    if (step) {
      return step * decade;
    }
  }
}
