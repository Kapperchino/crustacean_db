enum Progress {
    Waiting,
    Passed,
}

pub struct Interruption<F: FnMut()> {
    progress: Progress,
    consequence: F,
}

impl<F: FnMut()> Interruption<F> {
    pub fn causing(consequence: F) -> Self {
        Self {
            progress: Progress::Waiting,
            consequence,
        }
    }

    pub fn avoided(mut self) {
        self.progress = Progress::Passed;
    }
}

impl<F: FnMut()> Drop for Interruption<F> {
    fn drop(&mut self) {
        match self.progress {
            Progress::Passed => {}
            Progress::Waiting => (self.consequence)(),
        }
    }
}
