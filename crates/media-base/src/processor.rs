/// Pluggable in-place audio processor for 48 kHz mono float capture PCM
/// (echo cancellation, external noise cancellation, gain, custom DSP).
pub trait AudioProcessor: Send {
    /// Process one capture PCM frame in place (48 kHz mono f32, `[-1.0, 1.0]`).
    fn process_capture(&mut self, pcm: &mut [f32]);

    /// Receive the far-end playout reference frame (48 kHz mono f32). Default: no-op.
    fn feed_render(&mut self, _pcm: &[f32]) {}

    /// Reset internal filter or adaptation state. Default: no-op.
    fn reset(&mut self) {}
}
