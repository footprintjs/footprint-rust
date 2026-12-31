use super::*;

impl Machine {
    pub fn new(root: Context) -> Self {
        Self {
            count: root.counter.clone(),
            root,
            reserved: None,
            visits: BTreeMap::new(),
            paused: None,
            frames: VecDeque::new(),
            answer: None,
            answers: Vec::new(),
            current: "root".into(),
            branch_results: None,
            control: None,
        }
    }
    pub fn next(&mut self, prefix: &str, name: &str) -> Result<Context> {
        self.root.check()?;
        let key = format!("{prefix}{name}");
        let index = self
            .reserved
            .take()
            .unwrap_or_else(|| self.count.fetch_add(1, Ordering::Relaxed));
        let o = &self.root.options;
        if index >= o.max_stages {
            return Err(Error(format!(
                "stage limit {} reached at {key}",
                o.max_stages
            )));
        }
        let n = self.visits.entry(key.clone()).or_default();
        *n += 1;
        if !o.count_back_edges && *n > o.max_iterations {
            return Err(Error(format!("iteration limit reached at {key}")));
        }
        self.current = format!("{key}#{index}");
        let occurrence = self.root.at(&self.current);
        if let Some((source, relation, remaining)) = &mut self.control {
            occurrence.emit(
                crate::EventKind::Control,
                json!({"source": source, "relation": relation}),
            );
            *remaining -= 1;
            if *remaining == 0 {
                self.control = None;
            }
        }
        Ok(occurrence)
    }
    pub fn controls(&mut self, relation: &'static str, count: usize) {
        if count > 0 && !self.root.options.observers.is_empty() {
            self.control = Some((self.current.clone(), relation, count));
        }
    }
    pub fn back_edge(&mut self, prefix: &str, target: &str) -> Result<()> {
        self.controls("loop", 1);
        if self.root.options.count_back_edges {
            let key = format!("loop:{prefix}{target}");
            let n = self.visits.entry(key).or_default();
            *n += 1;
            if *n > self.root.options.max_iterations {
                return Err(Error::new(
                    crate::FailureKind::Limit,
                    format!("iteration limit reached at {target}"),
                ));
            }
        }
        Ok(())
    }
    pub fn pause(&mut self, id: String, data: Value) {
        self.paused = Some(Checkpoint {
            version: 2,
            integrity: String::new(),
            nonce: crate::sinks::identity(),
            revision: self.root.options.revision.clone(),
            settings: Checkpoint::settings(&self.root.options),
            paused_stage_id: id,
            pause_data: data,
            execution_count: self.count.load(Ordering::Relaxed),
            visit_counts: std::mem::take(&mut self.visits),
            chart: Value::Null,
            answers: std::mem::take(&mut self.answers),
            marks: self.root.hidden(),
            operations: self
                .root
                .operations
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone(),
            frames: Arc::default(),
        })
    }
    pub fn capture(&mut self, pc: usize, run: &mut Run, address: String) {
        if let Some(p) = &mut self.paused {
            p.frames_mut().push_front(Frame {
                pc,
                placements: placements(run),
                run: std::mem::take(run),
                address,
                placement: None,
                waits: Default::default(),
                items: None,
                branch_results: self.branch_results.take(),
            });
        }
    }
}
