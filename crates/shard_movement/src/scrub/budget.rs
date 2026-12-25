use crustacean_runtime::{fault::Fault, trigger::Watched};

pub struct Budget {
    most: i32,
    left: Watched<i32>,
}

impl Budget {
    pub fn new(most: i32) -> Self {
        assert!(most > 0, "an audit runs some task");
        Self {
            most,
            left: Watched::new(most),
        }
    }

    pub fn left(&self) -> i32 {
        self.left.get()
    }

    pub async fn available(&self) -> Result<(), Fault> {
        while self.left.get() == 0 {
            self.left.next_change().await?;
        }
        Ok(())
    }

    pub async fn take(&self) -> Result<(), Fault> {
        self.available().await?;
        self.left.set(self.left.get() - 1);
        Ok(())
    }

    pub fn give_back(&self) {
        let left = self.left.get() + 1;
        assert!(left <= self.most, "a task gives back what it took");
        self.left.set(left);
    }
}
