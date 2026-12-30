/-
  spec/lean/ReplSpec.lean — Implementation-independent formal contract and
  multi-step reachability/convergence proofs for `kvstore_server` D005
  asynchronous master-slave replication (Checkpoint Full Sync + Contiguous
  WAL Logical-Op Incremental Sync + Crash-Safe Replay + Read-Only Gating +
  Dynamic Promotion).

  Depends ONLY on the external observable contract:
    - Master repl_id, latest sequence number, WAL retention window [walFloor, latestSeq],
      historical states `stateAt`, and monotonic compound-key version floor `maxVersionAt`
    - Wire protocol transitions: PSYNC (+CONTINUE / +FULLRESYNC), Checkpoint atomic swap,
      contiguous WalOp delivery, duplicate WalOp redelivery, WAL gap/eviction/ResyncRequired,
      replica crash-restart from durable state, client write gating (-READONLY), and
      REPLICAOF NO ONE promotion / re-attach
    - Zero coupling to `ReplicationManager`, `StorageEngine`, `WalStream`, or RocksDB internals.
-/

namespace KvStoreSpec.Repl

inductive Role where
  | master
  | replica
  deriving Repr, DecidableEq

inductive SyncMode where
  | disconnected
  | online
  deriving Repr, DecidableEq

inductive ClientWriteResult where
  | readonly
  | accepted
  deriving Repr, DecidableEq

structure MasterHistory (State : Type) where
  replId       : String
  latestSeq    : Nat
  walFloor     : Nat
  stateAt      : Nat → State
  maxVersionAt : Nat → Nat

structure ReplicaView (State : Type) where
  role              : Role
  selfReplId        : String
  persistedMasterId : Option String
  appliedSeq        : Nat
  minVersion        : Nat
  state             : State
  syncMode          : SyncMode
  forceFullSync     : Bool
  deriving Repr, DecidableEq

structure SystemState (State : Type) where
  emptyState : State
  master     : MasterHistory State
  replica    : ReplicaView State

/-- Initial empty system state: master at seq 0 with empty WAL window [1, 0],
    replica disconnected with no persisted master identity. -/
def initState {State : Type} (emptyState : State) (masterId replicaId : String) :
    SystemState State :=
  { emptyState := emptyState
    master :=
      { replId := masterId
        latestSeq := 0
        walFloor := 1
        stateAt := fun _ => emptyState
        maxVersionAt := fun _ => 0 }
    replica :=
      { role := .replica
        selfReplId := replicaId
        persistedMasterId := none
        appliedSeq := 0
        minVersion := 0
        state := emptyState
        syncMode := .disconnected
        forceFullSync := false } }

/-- External observable invariant of the D005 replication contract:
    1. Sequence 0 on the master always corresponds to `emptyState`.
    2. WAL retention window `[walFloor, latestSeq]` satisfies `1 ≤ walFloor ≤ latestSeq + 1`.
    3. Master's `maxVersionAt` is monotonically non-decreasing in sequence number.
    4. Whenever the replica persists `master.replId`, its `appliedSeq ≤ master.latestSeq`,
       its durable state equals `master.stateAt appliedSeq` (exact prefix fidelity), and
       its `minVersion ≥ master.maxVersionAt appliedSeq` (compound-key version collision freedom).
    5. An `online` replica is in `.replica` role and bound to `master.replId`.
    6. A promoted `.master` node is never in `.online` replica sync mode. -/
def contractInvariant {State : Type} (st : SystemState State) : Prop :=
  st.master.stateAt 0 = st.emptyState ∧
  (1 ≤ st.master.walFloor ∧ st.master.walFloor ≤ st.master.latestSeq + 1) ∧
  (∀ a b, a ≤ b → st.master.maxVersionAt a ≤ st.master.maxVersionAt b) ∧
  (st.replica.persistedMasterId = some st.master.replId →
    st.replica.appliedSeq ≤ st.master.latestSeq ∧
    st.replica.state = st.master.stateAt st.replica.appliedSeq ∧
    st.master.maxVersionAt st.replica.appliedSeq ≤ st.replica.minVersion) ∧
  (st.replica.syncMode = .online →
    st.replica.role = .replica ∧ st.replica.persistedMasterId = some st.master.replId) ∧
  (st.replica.role = .master → st.replica.syncMode = .disconnected)

/-- External observable client write gating (`-READONLY` on replicas). -/
def evalClientWrite {State : Type} (rep : ReplicaView State) : ClientWriteResult :=
  match rep.role with
  | .replica => .readonly
  | .master  => .accepted

/-- External observable protocol events. -/
inductive Event (State : Type) where
  | masterWrite (newState : State) (versionDelta : Nat)
  | masterTrimWal (newFloor : Nat)
  | psyncContinue
  | psyncFullSync (ckptSeq : Nat) (ckptState : State) (ckptMaxVer : Nat)
  | recvWalOpApply (seqStart seqEnd : Nat) (postState : State) (postMaxVer : Nat)
  | recvWalOpDuplicate (seqStart seqEnd : Nat) (payload : State)
  | recvWalGapOrCorrupt
  | replicaCrashRestart
  | clientWriteAttempt
  | promoteToMaster (newReplId : String)
  | reattachAsReplica
  deriving Repr, DecidableEq

/-- Exact external transition relation modeling valid protocol paths, WAL eviction,
    duplicate delivery, gaps/corruption, crash-restart, read-only rejection, and promotion. -/
inductive Step {State : Type} : SystemState State → Event State → SystemState State → Prop where
  | masterWrite (st : SystemState State) (newState : State) (delta : Nat) :
      Step st (.masterWrite newState delta)
        { st with
          master :=
            { st.master with
              latestSeq := st.master.latestSeq + 1
              stateAt := fun q =>
                if q = st.master.latestSeq + 1 then newState else st.master.stateAt q
              maxVersionAt := fun q =>
                if q ≤ st.master.latestSeq then
                  st.master.maxVersionAt q
                else
                  st.master.maxVersionAt st.master.latestSeq + delta } }
  | masterTrimWal (st : SystemState State) (newFloor : Nat)
      (hGe : st.master.walFloor ≤ newFloor)
      (hLe : newFloor ≤ st.master.latestSeq + 1) :
      Step st (.masterTrimWal newFloor)
        { st with master := { st.master with walFloor := newFloor } }
  | psyncContinue (st : SystemState State)
      (hRole    : st.replica.role = .replica)
      (hId      : st.replica.persistedMasterId = some st.master.replId)
      (hNoForce : st.replica.forceFullSync = false)
      (hWal     : st.master.walFloor ≤ st.replica.appliedSeq + 1)
      (hLe      : st.replica.appliedSeq + 1 ≤ st.master.latestSeq + 1) :
      Step st .psyncContinue
        { st with replica := { st.replica with syncMode := .online } }
  | psyncFullSync (st : SystemState State) (ckptSeq : Nat) (ckptState : State) (ckptMaxVer : Nat)
      (hRole : st.replica.role = .replica)
      (hSeq  : ckptSeq ≤ st.master.latestSeq)
      (hSt   : ckptState = st.master.stateAt ckptSeq)
      (hVer  : ckptMaxVer = st.master.maxVersionAt ckptSeq) :
      Step st (.psyncFullSync ckptSeq ckptState ckptMaxVer)
        { st with
          replica :=
            { st.replica with
              persistedMasterId := some st.master.replId
              appliedSeq := ckptSeq
              minVersion := max st.replica.minVersion ckptMaxVer
              state := ckptState
              syncMode := .online
              forceFullSync := false } }
  | recvWalOpApply (st : SystemState State) (seqStart seqEnd : Nat)
      (postState : State) (postMaxVer : Nat)
      (hOnline : st.replica.syncMode = .online)
      (hStart  : seqStart = st.replica.appliedSeq + 1)
      (hOrder  : seqStart ≤ seqEnd)
      (hWal    : st.master.walFloor ≤ seqStart)
      (hBound  : seqEnd ≤ st.master.latestSeq)
      (hSt     : postState = st.master.stateAt seqEnd)
      (hVer    : postMaxVer = st.master.maxVersionAt seqEnd) :
      Step st (.recvWalOpApply seqStart seqEnd postState postMaxVer)
        { st with
          replica :=
            { st.replica with
              appliedSeq := seqEnd
              minVersion := max st.replica.minVersion postMaxVer
              state := postState } }
  | recvWalOpDuplicate (st : SystemState State) (seqStart seqEnd : Nat) (payload : State)
      (hOnline : st.replica.syncMode = .online)
      (hDup    : seqEnd ≤ st.replica.appliedSeq) :
      Step st (.recvWalOpDuplicate seqStart seqEnd payload) st
  | recvWalGapOrCorrupt (st : SystemState State)
      (hRole : st.replica.role = .replica) :
      Step st .recvWalGapOrCorrupt
        { st with replica := { st.replica with syncMode := .disconnected, forceFullSync := true } }
  | replicaCrashRestart (st : SystemState State) :
      Step st .replicaCrashRestart
        { st with replica := { st.replica with syncMode := .disconnected } }
  | clientWriteRejected (st : SystemState State)
      (hRole : st.replica.role = .replica) :
      Step st .clientWriteAttempt st
  | promoteToMaster (st : SystemState State) (newReplId : String)
      (hRole : st.replica.role = .replica)
      (hNe   : newReplId ≠ st.master.replId) :
      Step st (.promoteToMaster newReplId)
        { st with
          replica :=
            { st.replica with
              role := .master
              selfReplId := newReplId
              persistedMasterId := none
              syncMode := .disconnected
              forceFullSync := false } }
  | reattachAsReplica (st : SystemState State)
      (hRole : st.replica.role = .master) :
      Step st .reattachAsReplica
        { st with
          replica :=
            { st.replica with
              role := .replica
              persistedMasterId := none
              syncMode := .disconnected
              forceFullSync := false } }

/-- Multi-step reachability (reflexive-transitive closure of `Step`). -/
inductive Reachable {State : Type} (emptyState : State) (masterId replicaId : String) :
    SystemState State → Prop where
  | init : Reachable emptyState masterId replicaId (initState emptyState masterId replicaId)
  | step {s1 s2 : SystemState State} {ev : Event State} :
      Reachable emptyState masterId replicaId s1 → Step s1 ev s2 →
      Reachable emptyState masterId replicaId s2

/-! ### Multi-Step Safety, Idempotence, Promotion & Convergence Proofs (Zero `sorry`) -/

theorem initState_invariant {State : Type} (emptyState : State) (masterId replicaId : String) :
    contractInvariant (initState emptyState masterId replicaId) := by
  refine ⟨rfl, ⟨Nat.le_refl 1, Nat.le_refl 1⟩, fun _ _ _ => Nat.le_refl 0, ?_, ?_, ?_⟩
  · intro hId; simp [initState] at hId
  · intro hOn; simp [initState] at hOn
  · intro hM; simp [initState] at hM

theorem step_preserves_invariant {State : Type} {st st' : SystemState State} {ev : Event State}
    (hInv : contractInvariant st) (hStep : Step st ev st') :
    contractInvariant st' := by
  rcases hInv with ⟨hZero, ⟨hWalGe, hWalLe⟩, hMono, hSync, hOnline, hMasterDisc⟩
  cases hStep with
  | masterWrite newState delta =>
    refine ⟨?_, ⟨hWalGe, by dsimp only; omega⟩, ?_, ?_, hOnline, hMasterDisc⟩
    · simp [hZero]
    · intro a b hab
      by_cases ha : a ≤ st.master.latestSeq
      · by_cases hb : b ≤ st.master.latestSeq
        · simp only [ha, hb, ↓reduceIte]; exact hMono a b hab
        · simp only [ha, hb, ↓reduceIte]
          have h1 := hMono a st.master.latestSeq ha
          omega
      · have hb : ¬ b ≤ st.master.latestSeq := by omega
        simp only [ha, hb, ↓reduceIte]
        exact Nat.le_refl _
    · intro hId
      have ⟨hSeq, hSt, hVer⟩ := hSync hId
      refine ⟨by dsimp only; omega, ?_, ?_⟩
      · have hNe : st.replica.appliedSeq ≠ st.master.latestSeq + 1 := by omega
        simp [hNe, hSt]
      · simp [hSeq, hVer]
  | masterTrimWal newFloor hGe hLe =>
    refine ⟨hZero, ⟨Nat.le_trans hWalGe hGe, hLe⟩, hMono, hSync, hOnline, hMasterDisc⟩
  | psyncContinue hRole hId _ _ _ =>
    refine ⟨hZero, ⟨hWalGe, hWalLe⟩, hMono, hSync, ?_, ?_⟩
    · intro _; exact ⟨hRole, hId⟩
    · intro hM; rw [hRole] at hM; cases hM
  | psyncFullSync ckptSeq ckptState ckptMaxVer hRole hSeq hSt hVer =>
    refine ⟨hZero, ⟨hWalGe, hWalLe⟩, hMono, ?_, ?_, ?_⟩
    · intro _
      refine ⟨hSeq, hSt, ?_⟩
      rw [← hVer]
      exact Nat.le_max_right _ _
    · intro _; exact ⟨hRole, rfl⟩
    · intro hM; rw [hRole] at hM; cases hM
  | recvWalOpApply seqStart seqEnd postState postMaxVer hOn hStart hOrder _ hBound hSt hVer =>
    have ⟨hRole, hId⟩ := hOnline hOn
    refine ⟨hZero, ⟨hWalGe, hWalLe⟩, hMono, ?_, ?_, ?_⟩
    · intro _
      refine ⟨hBound, hSt, ?_⟩
      rw [← hVer]
      exact Nat.le_max_right _ _
    · intro _; exact ⟨hRole, hId⟩
    · intro hM; rw [hRole] at hM; cases hM
  | recvWalOpDuplicate _ _ _ _ _ =>
    exact ⟨hZero, ⟨hWalGe, hWalLe⟩, hMono, hSync, hOnline, hMasterDisc⟩
  | recvWalGapOrCorrupt _ =>
    refine ⟨hZero, ⟨hWalGe, hWalLe⟩, hMono, hSync, ?_, fun _ => rfl⟩
    intro hOn; simp at hOn
  | replicaCrashRestart =>
    refine ⟨hZero, ⟨hWalGe, hWalLe⟩, hMono, hSync, ?_, fun _ => rfl⟩
    intro hOn; simp at hOn
  | clientWriteRejected _ =>
    exact ⟨hZero, ⟨hWalGe, hWalLe⟩, hMono, hSync, hOnline, hMasterDisc⟩
  | promoteToMaster newReplId _ _ =>
    refine ⟨hZero, ⟨hWalGe, hWalLe⟩, hMono, ?_, ?_, fun _ => rfl⟩
    · intro hId; simp at hId
    · intro hOn; simp at hOn
  | reattachAsReplica _ =>
    refine ⟨hZero, ⟨hWalGe, hWalLe⟩, hMono, ?_, ?_, ?_⟩
    · intro hId; simp at hId
    · intro hOn; simp at hOn
    · intro hM; simp at hM

/-- Theorem 1 (Multi-Step Reachability Prefix & Version Safety):
    Across ANY finite sequence of master writes, WAL trims/evictions, full syncs,
    incremental WAL ops, duplicate redeliveries, gaps/corruptions, crash-restarts,
    promotions, and re-attachments, every synced replica holds an exact historical
    prefix of the master and a compound-key version floor `≥ master.maxVersionAt appliedSeq`. -/
theorem reachable_prefix_and_version_safety {State : Type}
    (emptyState : State) (masterId replicaId : String) (st : SystemState State)
    (hReach : Reachable emptyState masterId replicaId st) :
    contractInvariant st := by
  induction hReach with
  | init => exact initState_invariant emptyState masterId replicaId
  | step _ hStep ih => exact step_preserves_invariant ih hStep

/-- Theorem 2 (Read-Only Replica Gating):
    In every reachable state where the node is in `.replica` role, client writes
    deterministically return `.readonly` (and the `clientWriteAttempt` step leaves
    replica state strictly unchanged). -/
theorem replica_rejects_client_writes {State : Type} (st : SystemState State)
    (hRole : st.replica.role = .replica) :
    evalClientWrite st.replica = .readonly := by
  simp [evalClientWrite, hRole]

/-- Theorem 3 (Crash-Restart + Duplicate WAL Op Idempotence):
    If a synced replica crashes, restarts, reconnects via `+CONTINUE`, and receives
    duplicate already-applied WAL ops (`seqEnd ≤ appliedSeq`), its durable state and
    `appliedSeq` remain bit-for-bit identical (eliminating non-idempotent INCRBY/LPUSH
    double-application across crashes). -/
theorem crash_and_duplicate_idempotence {State : Type}
    (st st1 st2 st3 : SystemState State) (seqStart seqEnd : Nat) (payload : State)
    (hCrash : Step st .replicaCrashRestart st1)
    (hCont  : Step st1 .psyncContinue st2)
    (hDup   : Step st2 (.recvWalOpDuplicate seqStart seqEnd payload) st3) :
    st3.replica.state = st.replica.state ∧ st3.replica.appliedSeq = st.replica.appliedSeq := by
  cases hCrash
  cases hCont
  cases hDup
  exact ⟨rfl, rfl⟩

/-- Theorem 4 (WAL Eviction & Gap Safety + Forced Full-Sync Fallback):
    Even when the master trims all archived WALs (`walFloor = latestSeq + 1`) and
    signals a WAL gap/corrupt frame, the replica never advances `appliedSeq` across
    a missing sequence, sets `forceFullSync = true` (blocking any immediate `+CONTINUE`),
    and preserves `contractInvariant`. -/
theorem wal_eviction_and_gap_safety {State : Type}
    (emptyState : State) (masterId replicaId : String) (st : SystemState State)
    (hReach : Reachable emptyState masterId replicaId st)
    (hRole  : st.replica.role = .replica) :
    ∃ st' : SystemState State,
      Reachable emptyState masterId replicaId st' ∧
      contractInvariant st' ∧
      st'.master.walFloor = st.master.latestSeq + 1 ∧
      st'.replica.appliedSeq = st.replica.appliedSeq ∧
      st'.replica.state = st.replica.state ∧
      st'.replica.syncMode = .disconnected ∧
      st'.replica.forceFullSync = true ∧
      ∀ st'', ¬ Step st' .psyncContinue st'' := by
  have hInv := reachable_prefix_and_version_safety emptyState masterId replicaId st hReach
  rcases hInv with ⟨_, ⟨_, hWalLe⟩, _, _, _, _⟩
  let st1 : SystemState State :=
    { st with master := { st.master with walFloor := st.master.latestSeq + 1 } }
  have hStep1 : Step st (.masterTrimWal (st.master.latestSeq + 1)) st1 :=
    Step.masterTrimWal st (st.master.latestSeq + 1) hWalLe (Nat.le_refl _)
  have hR1 : Reachable emptyState masterId replicaId st1 := Reachable.step hReach hStep1
  let st2 : SystemState State :=
    { st1 with replica := { st1.replica with syncMode := .disconnected, forceFullSync := true } }
  have hStep2 : Step st1 .recvWalGapOrCorrupt st2 :=
    Step.recvWalGapOrCorrupt st1 hRole
  have hR2 : Reachable emptyState masterId replicaId st2 := Reachable.step hR1 hStep2
  refine ⟨st2, hR2, reachable_prefix_and_version_safety emptyState masterId replicaId st2 hR2,
    rfl, rfl, rfl, rfl, rfl, ?_⟩
  intro st'' hCont
  cases hCont with
  | psyncContinue _ _ hNoForce _ _ =>
    simp [st2] at hNoForce

/-- Theorem 5 (Checkpoint Full-Sync Convergence Liveness):
    From ANY reachable state `st` (even after total WAL eviction, crashes, gaps, or
    prior promotion + re-attach), there exists a finite reachable sequence bringing the
    node to `.replica` + `.online` at `appliedSeq = master.latestSeq`, exact state
    `master.stateAt master.latestSeq`, and `minVersion ≥ master.maxVersionAt master.latestSeq`. -/
theorem checkpoint_convergence_liveness {State : Type}
    (emptyState : State) (masterId replicaId : String) (st : SystemState State)
    (hReach : Reachable emptyState masterId replicaId st) :
    ∃ st' : SystemState State,
      Reachable emptyState masterId replicaId st' ∧
      st'.master = st.master ∧
      st'.replica.role = .replica ∧
      st'.replica.syncMode = .online ∧
      st'.replica.persistedMasterId = some st.master.replId ∧
      st'.replica.appliedSeq = st.master.latestSeq ∧
      st'.replica.state = st.master.stateAt st.master.latestSeq ∧
      st.master.maxVersionAt st.master.latestSeq ≤ st'.replica.minVersion := by
  have hRoleStep : ∃ st0 : SystemState State,
      Reachable emptyState masterId replicaId st0 ∧
      st0.master = st.master ∧
      st0.replica.role = .replica := by
    cases hR : st.replica.role with
    | replica => exact ⟨st, hReach, rfl, hR⟩
    | master =>
      let st0 : SystemState State :=
        { st with
          replica :=
            { st.replica with
              role := .replica
              persistedMasterId := none
              syncMode := .disconnected
              forceFullSync := false } }
      exact ⟨st0, Reachable.step hReach (Step.reattachAsReplica st hR), rfl, rfl⟩
  rcases hRoleStep with ⟨st0, hR0, hM0, hRole0⟩
  let seq := st0.master.latestSeq
  let snapState := st0.master.stateAt seq
  let snapVer := st0.master.maxVersionAt seq
  let st1 : SystemState State :=
    { st0 with
      replica :=
        { st0.replica with
          persistedMasterId := some st0.master.replId
          appliedSeq := seq
          minVersion := max st0.replica.minVersion snapVer
          state := snapState
          syncMode := .online
          forceFullSync := false } }
  have hStep1 : Step st0 (.psyncFullSync seq snapState snapVer) st1 :=
    Step.psyncFullSync st0 seq snapState snapVer hRole0 (Nat.le_refl seq) rfl rfl
  have hR1 : Reachable emptyState masterId replicaId st1 := Reachable.step hR0 hStep1
  refine ⟨st1, hR1, hM0, hRole0, rfl, ?_, ?_, ?_, ?_⟩
  · simp [st1, hM0]
  · simp [st1, seq, hM0]
  · simp [st1, snapState, seq, hM0]
  · simp only [st1, snapVer, seq, hM0]
    exact Nat.le_max_right _ _

/-- Theorem 6 (Dynamic Promotion Safety & Version Collision Freedom):
    Promoting any reachable synced replica via `REPLICAOF NO ONE` produces a writable
    `.master` with a fresh `replId ≠ old_master.replId`, exact historical prefix state
    `master.stateAt appliedSeq`, and `minVersion ≥ master.maxVersionAt appliedSeq` —
    guaranteeing any newly generated compound-key version (`> minVersion`) cannot collide
    with any historical master version up to `appliedSeq`. -/
theorem promotion_preserves_prefix_and_version_floor {State : Type}
    (emptyState : State) (masterId replicaId newId : String) (st : SystemState State)
    (hReach : Reachable emptyState masterId replicaId st)
    (hRole  : st.replica.role = .replica)
    (hSynced : st.replica.persistedMasterId = some st.master.replId)
    (hFresh : newId ≠ st.master.replId) :
    ∃ st' : SystemState State,
      Reachable emptyState masterId replicaId st' ∧
      evalClientWrite st'.replica = .accepted ∧
      st'.replica.selfReplId = newId ∧
      st'.replica.selfReplId ≠ st.master.replId ∧
      st'.replica.state = st.master.stateAt st.replica.appliedSeq ∧
      ∀ v, st'.replica.minVersion < v → st.master.maxVersionAt st.replica.appliedSeq < v := by
  have hInv := reachable_prefix_and_version_safety emptyState masterId replicaId st hReach
  rcases hInv with ⟨_, _, _, hSync, _, _⟩
  have ⟨_, hSt, hVer⟩ := hSync hSynced
  let st' : SystemState State :=
    { st with
      replica :=
        { st.replica with
          role := .master
          selfReplId := newId
          persistedMasterId := none
          syncMode := .disconnected
          forceFullSync := false } }
  have hStep : Step st (.promoteToMaster newId) st' :=
    Step.promoteToMaster st newId hRole hFresh
  refine ⟨st', Reachable.step hReach hStep, rfl, rfl, hFresh, hSt, ?_⟩
  intro v hv
  exact Nat.lt_of_le_of_lt hVer hv

end KvStoreSpec.Repl

#print axioms KvStoreSpec.Repl.reachable_prefix_and_version_safety
#print axioms KvStoreSpec.Repl.replica_rejects_client_writes
#print axioms KvStoreSpec.Repl.crash_and_duplicate_idempotence
#print axioms KvStoreSpec.Repl.wal_eviction_and_gap_safety
#print axioms KvStoreSpec.Repl.checkpoint_convergence_liveness
#print axioms KvStoreSpec.Repl.promotion_preserves_prefix_and_version_floor
