use super::*;

impl Flow {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn stage(
        self,
        id: impl Into<String>,
        body: impl Fn(&mut Scope<'_>) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        self.then(Stage::new(id, body))
    }
    pub fn then(mut self, stage: Stage) -> Self {
        self.steps.push(Step::Stage(Box::new(stage)));
        self
    }
    pub fn streaming(
        self,
        id: &str,
        stream: &str,
        body: impl Fn(&mut Scope<'_>) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        self.then(Stage::new(id, body).streaming(stream))
    }
    pub fn decide(
        mut self,
        id: impl Into<String>,
        choose: impl Fn(&mut Scope<'_>) -> Result<String> + Send + Sync + 'static,
        branches: Vec<Stage>,
    ) -> Self {
        self.steps
            .push(Step::Decide(id.into(), Box::new(choose), branches, None));
        self
    }
    pub fn decide_or(
        mut self,
        id: &str,
        choose: impl Fn(&mut Scope<'_>) -> Result<String> + Send + Sync + 'static,
        branches: Vec<Stage>,
        fallback: &str,
    ) -> Self {
        self.steps.push(Step::Decide(
            id.into(),
            Box::new(choose),
            branches,
            Some(fallback.into()),
        ));
        self
    }
    pub fn decide_rules(
        self,
        id: &str,
        rules: Vec<Rule>,
        fallback: &str,
        branches: Vec<Stage>,
    ) -> Self {
        let default = fallback.to_owned();
        self.decide_or(
            id,
            move |s| crate::decide(s, &rules, &default),
            branches,
            fallback,
        )
    }
    pub fn select(
        self,
        id: &str,
        choose: impl Fn(&mut Scope<'_>) -> Result<Vec<String>> + Send + Sync + 'static,
        branches: Vec<Stage>,
    ) -> Self {
        let mut f = self;
        f.steps
            .push(Step::Select(id.into(), Box::new(choose), branches, None));
        f
    }
    pub fn select_with(
        mut self,
        id: &str,
        choose: impl Fn(&mut Scope<'_>) -> Result<Vec<String>> + Send + Sync + 'static,
        branches: Vec<Stage>,
        policy: FailurePolicy,
    ) -> Self {
        self.steps.push(Step::Select(
            id.into(),
            Box::new(choose),
            branches,
            Some(policy),
        ));
        self
    }
    pub fn select_rules(self, id: &str, rules: Vec<Rule>, branches: Vec<Stage>) -> Self {
        self.select(id, move |s| crate::select(s, &rules), branches)
    }
    pub fn fork(self, stages: Vec<Stage>) -> Self {
        let mut f = self;
        f.steps.push(Step::Fork(stages, None));
        f
    }
    pub fn fork_with(mut self, stages: Vec<Stage>, policy: FailurePolicy) -> Self {
        self.steps.push(Step::Fork(stages, Some(policy)));
        self
    }
    pub fn repeat_until(
        mut self,
        id: impl Into<String>,
        target: impl Into<String>,
        until: impl Fn(&mut Scope<'_>) -> Result<bool> + Send + Sync + 'static,
    ) -> Self {
        self.steps
            .push(Step::Loop(id.into(), target.into(), Box::new(until)));
        self
    }
    pub fn subflow(
        self,
        id: impl Into<String>,
        child: Flow,
        input: &[(&str, &str)],
        output: &[(&str, &str)],
    ) -> Self {
        self.subflow_with(id, child, Mapping::fields(input, output))
    }
    pub fn lazy_subflow(
        self,
        id: &str,
        resolve: impl Fn() -> Result<Flow> + Send + Sync + 'static,
        input: &[(&str, &str)],
        output: &[(&str, &str)],
    ) -> Self {
        self.lazy_subflow_with(id, resolve, Mapping::fields(input, output))
    }
    pub fn subflow_with(mut self, id: impl Into<String>, child: Flow, mapping: Mapping) -> Self {
        self.steps.push(Step::Mount(
            id.into(),
            Child::Ready(child),
            Box::new(mapping),
        ));
        self
    }
    /// Resolve a native graph from this invocation's parent state. Resolve
    /// again on restore and check its shape before resuming child work.
    pub fn dynamic_subflow(
        mut self,
        id: &str,
        resolve: impl Fn(&mut Scope<'_>) -> Result<Flow> + Send + Sync + 'static,
        mapping: Mapping,
    ) -> Self {
        self.steps.push(Step::Mount(
            id.into(),
            Child::Dynamic(Box::new(resolve)),
            Box::new(mapping),
        ));
        self
    }
    pub fn lazy_subflow_with(
        mut self,
        id: &str,
        resolve: impl Fn() -> Result<Flow> + Send + Sync + 'static,
        mapping: Mapping,
    ) -> Self {
        self.steps.push(Step::Mount(
            id.into(),
            Child::Lazy(Box::new(move |_| resolve())),
            Box::new(mapping),
        ));
        self
    }
    /// Project only successful per-item results, keeping null slots for failures.
    pub fn item_output(
        mut self,
        id: &str,
        project: impl Fn(usize, &State) -> Result<Value> + Send + Sync + 'static,
    ) -> Self {
        self.projections.insert(id.into(), Box::new(project));
        self
    }
    /// Execute bounded child flows and collect their outputs in input order.
    /// Use `start` and `resume` for pausable items. Waiting items are offered
    /// in index order. On resume only the current item's factory is called
    /// again. It must recreate the same graph from the saved input and index.
    pub fn parallel_for_each(
        mut self,
        id: &str,
        source: &str,
        into: &str,
        max: usize,
        policy: FailurePolicy,
        build: impl Fn(&Value, usize) -> Result<Flow> + Send + Sync + 'static,
    ) -> Self {
        self.steps.push(Step::Each(
            id.into(),
            source.into(),
            into.into(),
            max,
            Box::new(build),
            policy,
        ));
        self
    }
    pub(crate) fn add_workload(mut self, id: &str, work: crate::strategy::Workload) -> Self {
        self.steps.push(Step::Workload(id.into(), Box::new(work)));
        self
    }
    pub fn pausable(
        mut self,
        id: &str,
        ask: impl Fn(&mut Scope<'_>) -> Result<Option<Value>> + Send + Sync + 'static,
        resume: impl Fn(&mut Scope<'_>, &Value) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        self.steps
            .push(Step::Pause(id.into(), Box::new(ask), Box::new(resume)));
        self
    }
    pub fn budget(mut self, budget: Duration) -> Self {
        self.budget = Some(budget);
        self
    }
    pub fn is_empty(&self) -> bool {
        self.steps.is_empty()
    }
    pub fn nodes(&self) -> Vec<Node> {
        self.steps
            .iter()
            .enumerate()
            .map(|(i, step)| {
                let mut node = step.describe();
                if let Some(settings) = self.settings.get(&(i + 1)) {
                    settings.describe(node.details.get_or_insert_with(|| json!({})));
                }
                node
            })
            .collect()
    }

    pub fn graph(&self) -> Value {
        self.shape(false)
    }

    pub(crate) fn checkpoint_shape(&self) -> Value {
        // Leave room under the JSON reader limit for frames and metadata.
        // Bound linear nesting before constructing a long chain of Values.
        self.shape(self.exceeds_link_depth(64))
    }

    fn shape(&self, flat: bool) -> Value {
        let mut shape = json!({"nodes":self.nodes(),"schema":self.schema,"budget":self.budget,"spec":null,"projections":self.projections.keys().collect::<Vec<_>>()});
        shape["spec"] = self.build_spec(flat);
        shape
    }

    pub(crate) fn matches_checkpoint_shape(&self, saved: &Value) -> bool {
        let mut expected = self.checkpoint_shape();
        // Some older linked charts were still small enough to be read.
        // Check the full node tree before rebuilding that legacy layout.
        if expected["spec"].is_array()
            && saved["spec"].is_object()
            && expected["nodes"] == saved["nodes"]
        {
            expected["spec"] = self.to_spec();
        }
        &expected == saved
    }
    pub fn validate(&self) -> Result<()> {
        self.validate_settings()?;
        if let Some(schema) = &self.schema {
            crate::contract::check_schema(&schema.input)?;
            crate::contract::check_schema(&schema.output)?;
        }
        if let Some(limit) = self.budget {
            if limit.is_zero() {
                return Err(Error("budget must be positive".into()));
            }
            let report = self.time_budget();
            if report.over {
                return Err(Error(format!(
                    "declared {}ms exceeds budget {}ms",
                    report.known_ms,
                    limit.as_millis()
                )));
            }
        }
        if self.projections.keys().any(|name| {
            !self
                .steps
                .iter()
                .any(|step| matches!(step,Step::Each(id,..) if id==name))
        }) {
            return Err(Error("no fanout for item projection".into()));
        }
        let mut names = HashSet::new();
        for (pos, step) in self.steps.iter().enumerate() {
            if let Some(id) = step.id() {
                check_unique(&mut names, id)?
            }
            match step {
                Step::Stage(s) => {
                    if s.converge.is_some() {
                        return Err(Error("converge_at requires a branch".into()));
                    }
                    if s.loop_target.is_some() {
                        return Err(Error("loop_to requires a decider branch".into()));
                    }
                    s.validate()?
                }
                Step::Decide(_, _, branches, _)
                | Step::Select(_, _, branches, _)
                | Step::Fork(branches, _) => {
                    if branches.is_empty() {
                        return Err(Error("empty branch list".into()));
                    }
                    for stage in branches {
                        stage.validate()?;
                        if stage.catch_into.is_some() && !matches!(step, Step::Decide(..)) {
                            return Err(Error(
                                "a parallel branch cannot catch into the parent".into(),
                            ));
                        }
                        if let Some(target) = &stage.converge
                            && !self.steps[pos + 1..].iter().any(|s| s.id() == Some(target))
                        {
                            return Err(Error("missing diagram target".into()));
                        }
                        if let Some(target) = &stage.loop_target
                            && (!matches!(step, Step::Decide(..))
                                || !self.steps[..=pos].iter().any(|s| s.id() == Some(target)))
                        {
                            return Err(Error(format!("invalid branch loop target {target}")));
                        }
                        check_unique(&mut names, &stage.id)?
                    }
                    if let Step::Decide(_, _, _, Some(fallback)) = step
                        && !branches.iter().any(|s| s.id == *fallback)
                    {
                        return Err(Error(format!("unknown default branch {fallback}")));
                    }
                }
                Step::Loop(_, target, _)
                    if !self.steps[..pos].iter().any(|s| s.id() == Some(target)) =>
                {
                    return Err(Error(format!("invalid loop target {target}")));
                }
                Step::Mount(_, c, map) => {
                    map.validate()?;
                    if let Child::Ready(child) = c {
                        child.validate()?
                    }
                }
                Step::Each(_, _, _, 0, ..) => {
                    return Err(Error("maxBranches must be positive".into()));
                }
                _ => {}
            }
        }
        Ok(())
    }
}
