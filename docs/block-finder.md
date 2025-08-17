# BlockFinder: Inclusive-OR Join 동적 WaitSet 관리

## 개요

BlockFinder는 BPMN 프로세스에서 **Inclusive-OR Join**의 동적 WaitSet을 정확하게 계산하고 관리하는 시스템입니다. 복합 구조의 프로세스에서도 실제로 실행된 경로만을 추적하여 OR-Join의 발화 조건을 정확히 판단합니다.

## 핵심 개념

### 1. Region (영역)
OR-Join에서 역방향으로 도달 가능한 모든 FlowNode들의 집합입니다. 이 영역 내의 모든 경로는 결국 해당 OR-Join으로 수렴됩니다.

### 2. Entry Frontier (진입 경계)
Region 밖에서 안으로 들어오는 SequenceFlow들의 집합입니다. 이 경계를 통과하는 토큰들이 OR-Join의 WaitSet 계산에 영향을 줍니다.

### 3. Dynamic Expected Calculation (동적 Expected 계산)
정적 매핑이 아닌, 실제 실행 시점에서 선택된 경로에 따라 동적으로 expected incoming flows를 계산하는 방식입니다.

## 코드 구조 및 상세 분석

### 데이터 모델

```python
@dataclass
class OrJoinBlock:
    joinRef: str                                  # InclusiveGateway(Join)의 id
    regionNodes: Set[str]                         # postdominated 영역 (FlowNode.id)
    entryFrontier: Set[str]                       # Region 밖→안으로 들어오는 SequenceFlow.id
    frontierToJoinIncoming: Dict[str, Set[str]]   # frontier SF -> {join.incoming SF}
```

**Line-by-Line 분석:**
- `joinRef`: 분석 대상인 OR-Join의 식별자
- `regionNodes`: OR-Join이 지배하는 영역의 모든 노드들
- `entryFrontier`: 이 영역으로 토큰이 진입하는 경계 flows
- `frontierToJoinIncoming`: 각 frontier에서 최종적으로 도달하는 OR-Join의 incoming flows (정적 분석용)

### Region 계산 로직

```python
def build_or_join_blocks(defs: Definitions) -> Dict[str, OrJoinBlock]:
    """
    모든 Inclusive-OR Join에 대해 Block(Region/Frontier/Mapping) 사전 계산
    """
    blocks: Dict[str, OrJoinBlock] = {}

    for nid, node in defs.flowNode.items():
        if not _is_inclusive_join(defs, nid):
            continue

        J = nid
        
        # OR-Join을 위한 더 실용적인 region 계산
        # J에서 역방향으로 탐색하되, Start나 다른 Join은 제외
        region_nodes = set()
        visited = set()
        stack = [J]
        
        while stack:
            cur = stack.pop()
            if cur in visited:
                continue
            visited.add(cur)
            region_nodes.add(cur)
            
            # 역방향 탐색 - 단, Start 이벤트나 다른 Gateway까지만
            preds = _predecessors(defs, cur)
            for pred in preds:
                pred_node = defs.flowNode[pred]
                # Start 이벤트는 region에 포함하지 않음
                if isinstance(pred_node, StartEvent):
                    continue
                # Parallel Gateway는 region에 포함하지 않음 (split/join 모두)
                if isinstance(pred_node, ParallelGateway):
                    continue
                # 다른 Inclusive Join은 region에 포함하지 않음
                if _is_inclusive_join(defs, pred) and pred != J:
                    continue
                if pred not in visited:
                    stack.append(pred)
```

**Line-by-Line 분석:**

1. **초기화 (라인 5-8)**
   ```python
   blocks: Dict[str, OrJoinBlock] = {}
   for nid, node in defs.flowNode.items():
       if not _is_inclusive_join(defs, nid):
           continue
   ```
   - 모든 FlowNode를 순회하며 Inclusive Join만 처리

2. **역방향 DFS 초기화 (라인 10-16)**
   ```python
   J = nid
   region_nodes = set()
   visited = set()
   stack = [J]
   ```
   - OR-Join `J`에서 시작하여 역방향으로 탐색
   - DFS를 위한 스택과 방문 추적 집합 초기화

3. **DFS 메인 루프 (라인 18-22)**
   ```python
   while stack:
       cur = stack.pop()
       if cur in visited:
           continue
       visited.add(cur)
       region_nodes.add(cur)
   ```
   - 스택에서 노드를 꺼내어 방문 처리
   - 현재 노드를 region에 추가

4. **경계 조건 처리 (라인 24-35)**
   ```python
   preds = _predecessors(defs, cur)
   for pred in preds:
       pred_node = defs.flowNode[pred]
       # Start 이벤트는 region에 포함하지 않음
       if isinstance(pred_node, StartEvent):
           continue
       # Parallel Gateway는 region에 포함하지 않음
       if isinstance(pred_node, ParallelGateway):
           continue
       # 다른 Inclusive Join은 region에 포함하지 않음
       if _is_inclusive_join(defs, pred) and pred != J:
           continue
       if pred not in visited:
           stack.append(pred)
   ```
   - **StartEvent 제외**: 프로세스 시작점은 region 밖
   - **ParallelGateway 제외**: 병렬 분기점은 region 경계
   - **다른 InclusiveJoin 제외**: 중첩된 OR-Join 간 경계 설정

### Entry Frontier 계산

```python
# entry frontier: region 밖 -> 안으로 들어오는 flows
entry: Set[str] = set()
for sf_id, sf in defs.sequenceFlow.items():
    if sf.sourceRef not in region_nodes and sf.targetRef in region_nodes:
        entry.add(sf_id)
```

**Line-by-Line 분석:**
- **라인 2-4**: 모든 SequenceFlow를 검사
- **라인 3**: `sourceRef`가 region 밖, `targetRef`가 region 안인 flow 식별
- **라인 4**: 해당 flow를 entry frontier에 추가

### 정적 매핑 계산

```python
# frontier -> join incoming 매핑
f2in: Dict[str, Set[str]] = defaultdict(set)
for f in entry:
    start = defs.sequenceFlow[f].targetRef
    # region 내부에서 J로 가는 경로 추적
    stack = [start]
    visited = set()
    while stack:
        cur = stack.pop()
        if cur in visited:
            continue
        visited.add(cur)
        
        # cur에서 J로 직행하는 flow 찾기
        for sf_id in defs.flowNode[cur].outgoing:
            sf = defs.sequenceFlow[sf_id]
            if sf.targetRef == J:
                f2in[f].add(sf.id)
        
        # region 내부 다음 노드로 계속
        for sf_id in defs.flowNode[cur].outgoing:
            nxt = defs.sequenceFlow[sf_id].targetRef
            if nxt in region_nodes and nxt != J and nxt not in visited:
                stack.append(nxt)
```

**Line-by-Line 분석:**

1. **초기화 (라인 2-5)**
   ```python
   f2in: Dict[str, Set[str]] = defaultdict(set)
   for f in entry:
       start = defs.sequenceFlow[f].targetRef
   ```
   - 각 frontier flow에 대해 매핑 계산
   - frontier flow의 target 노드에서 시작

2. **region 내부 DFS (라인 6-11)**
   ```python
   stack = [start]
   visited = set()
   while stack:
       cur = stack.pop()
       if cur in visited:
           continue
       visited.add(cur)
   ```
   - region 내부에서만 탐색 진행

3. **직접 연결 검사 (라인 13-17)**
   ```python
   for sf_id in defs.flowNode[cur].outgoing:
       sf = defs.sequenceFlow[sf_id]
       if sf.targetRef == J:
           f2in[f].add(sf.id)
   ```
   - 현재 노드에서 OR-Join으로 직접 가는 flow 찾기
   - 해당 flow를 frontier 매핑에 추가

4. **계속 탐색 (라인 19-23)**
   ```python
   for sf_id in defs.flowNode[cur].outgoing:
       nxt = defs.sequenceFlow[sf_id].targetRef
       if nxt in region_nodes and nxt != J and nxt not in visited:
           stack.append(nxt)
   ```
   - region 내부의 다음 노드들을 스택에 추가
   - OR-Join이 아니고 아직 방문하지 않은 노드만

## 동적 실행 로직

### complete_ex 함수 구조

```python
def complete_ex(
    definitions: Definitions,
    processInstanceState: dict,
    completedFlowNodeRef: str,
    sequenceFlowConditionEvaluation: Dict[str, bool],
    orJoinBlocks: Optional[Dict[str, OrJoinBlock]] = None,
) -> Tuple[List[str], List[str], Dict[str, dict]]:
```

**매개변수 분석:**
- `definitions`: BPMN 프로세스 정의
- `processInstanceState`: 현재 프로세스 인스턴스 상태
- `completedFlowNodeRef`: 방금 완료된 노드의 ID
- `sequenceFlowConditionEvaluation`: 각 SequenceFlow의 조건 평가 결과
- `orJoinBlocks`: 사전 계산된 OR-Join 블록 정보

**반환값:**
- `List[str]`: 다음 실행할 FlowNode들의 ID 목록
- `List[str]`: 방금 실행된 SequenceFlow들의 ID 목록  
- `Dict[str, dict]`: OR-Join context 업데이트 패치

### 핵심 헬퍼 함수: _emit

```python
def _emit(sf_id: str):
    nonlocal next_nodes, taken_flows
    taken_flows.append(sf_id)
    next_nodes.append(defs.sequenceFlow[sf_id].targetRef)

    # OR-Join으로 직접 들어가는 flow인 경우 arrivedAdd에 기록
    if orJoinBlocks:
        for jref, blk in orJoinBlocks.items():
            t = defs.sequenceFlow[sf_id].targetRef
            if t == jref:
                or_join_patch[jref]["arrivedAdd"].add(sf_id)
```

**Line-by-Line 분석:**
- **라인 2-4**: flow 실행 기록 및 다음 노드 추가
- **라인 6-10**: OR-Join으로 직접 들어가는 경우 arrived에 기록

### 동적 Expected 계산 함수

```python
def _update_or_join_expected_for_flows(
    defs: Definitions,
    taken_flows: List[str], 
    orJoinBlocks: Optional[Dict[str, OrJoinBlock]], 
    or_join_patch: Dict[str, dict]
):
    """실제로 선택된 flows에 대해 OR-Join expected를 동적으로 계산하여 업데이트"""
    if not orJoinBlocks:
        return
        
    for sf_id in taken_flows:
        for jref, blk in orJoinBlocks.items():
            # OR-Join으로 직접 들어가는 flow인 경우 expected에 추가
            target = defs.sequenceFlow[sf_id].targetRef
            if target == jref:
                or_join_patch[jref]["expectedAdd"].add(sf_id)
            # Region 내부의 flow에서 동적 경로 계산
            elif target in blk.regionNodes:
                dynamic_incomings = _compute_dynamic_expected_for_flow(
                    defs, sf_id, jref, blk.regionNodes
                )
                for incoming in dynamic_incomings:
                    or_join_patch[jref]["expectedAdd"].add(incoming)
```

**Line-by-Line 분석:**

1. **매개변수 검증 (라인 7-9)**
   ```python
   if not orJoinBlocks:
       return
   ```
   - OR-Join 블록이 없으면 처리하지 않음

2. **각 선택된 flow 처리 (라인 11-12)**
   ```python
   for sf_id in taken_flows:
       for jref, blk in orJoinBlocks.items():
   ```
   - 실제로 실행된 flow들만 처리
   - 각 OR-Join에 대해 영향 검사

3. **직접 연결 처리 (라인 13-16)**
   ```python
   target = defs.sequenceFlow[sf_id].targetRef
   if target == jref:
       or_join_patch[jref]["expectedAdd"].add(sf_id)
   ```
   - flow가 OR-Join으로 직접 가는 경우
   - 해당 flow를 expected에 즉시 추가

4. **region 내부 동적 계산 (라인 17-22)**
   ```python
   elif target in blk.regionNodes:
       dynamic_incomings = _compute_dynamic_expected_for_flow(
           defs, sf_id, jref, blk.regionNodes
       )
       for incoming in dynamic_incomings:
           or_join_patch[jref]["expectedAdd"].add(incoming)
   ```
   - flow의 target이 region 내부인 경우
   - 동적으로 도달 가능한 incoming flows 계산
   - 계산된 incomings를 expected에 추가

### 동적 경로 계산 함수

```python
def _compute_dynamic_expected_for_flow(
    defs: Definitions, 
    flow_id: str, 
    join_id: str, 
    region_nodes: Set[str]
) -> Set[str]:
    """특정 flow에서 시작하여 join까지 도달 가능한 실제 incoming들을 계산"""
    start_node = defs.sequenceFlow[flow_id].targetRef
    if start_node not in region_nodes:
        return set()
    
    reachable_incomings = set()
    visited = set()
    stack = [start_node]
    
    while stack:
        node = stack.pop()
        if node in visited:
            continue
        visited.add(node)
        
        # 현재 노드가 join이면 들어오는 flow를 기록
        if node == join_id:
            # flow_id가 이 노드로 직접 들어오는 경우는 이미 처리됨
            continue
            
        # 현재 노드의 outgoing flows 확인
        for sf_id in defs.flowNode[node].outgoing:
            sf = defs.sequenceFlow[sf_id]
            if sf.targetRef == join_id:
                reachable_incomings.add(sf.id)
            elif sf.targetRef in region_nodes and sf.targetRef not in visited:
                stack.append(sf.targetRef)
                
    return reachable_incomings
```

**Line-by-Line 분석:**

1. **초기 검증 (라인 8-10)**
   ```python
   start_node = defs.sequenceFlow[flow_id].targetRef
   if start_node not in region_nodes:
       return set()
   ```
   - flow의 target 노드가 region 밖이면 빈 집합 반환

2. **DFS 초기화 (라인 12-15)**
   ```python
   reachable_incomings = set()
   visited = set()
   stack = [start_node]
   ```
   - 도달 가능한 incoming flows 추적용 집합
   - DFS를 위한 방문 추적 및 스택

3. **DFS 메인 루프 (라인 17-22)**
   ```python
   while stack:
       node = stack.pop()
       if node in visited:
           continue
       visited.add(node)
   ```
   - 표준 DFS 탐색 패턴

4. **join 노드 도달 시 처리 (라인 24-27)**
   ```python
   if node == join_id:
       # flow_id가 이 노드로 직접 들어오는 경우는 이미 처리됨
       continue
   ```
   - join에 도달했지만 직접 연결은 이미 처리되었으므로 스킵

5. **outgoing flows 검사 (라인 29-35)**
   ```python
   for sf_id in defs.flowNode[node].outgoing:
       sf = defs.sequenceFlow[sf_id]
       if sf.targetRef == join_id:
           reachable_incomings.add(sf.id)
       elif sf.targetRef in region_nodes and sf.targetRef not in visited:
           stack.append(sf.targetRef)
   ```
   - join으로 직접 가는 flow 발견 시 결과에 추가
   - region 내부의 다른 노드는 계속 탐색

## Gateway별 처리 로직

### 1. 일반 노드 (Task, Event 등)

```python
# 1) 일반 노드 (Task/Start/중간이벤트)
if not isinstance(n, (ExclusiveGateway, InclusiveGateway, ParallelGateway)):
    for sf_id in n.outgoing:
        sf = defs.sequenceFlow[sf_id]
        ok = sequenceFlowConditionEvaluation.get(sf.id, True)
        if ok or sf.defaultFlow:
            _emit(sf_id)
    
    # 일반 노드의 outgoing에 대해 OR-Join expected 업데이트
    _update_or_join_expected_for_flows(defs, taken_flows, orJoinBlocks, or_join_patch)
    return list(dict.fromkeys(next_nodes)), list(dict.fromkeys(taken_flows)), or_join_patch
```

**처리 로직:**
- 모든 outgoing flows를 조건에 따라 실행
- 실행된 flows에 대해 동적 expected 계산 수행

### 2. Parallel Split

```python
# Parallel Split
if _is_parallel_split(defs, n.id):
    for sf_id in n.outgoing:
        _emit(sf_id)
    
    # Parallel Split은 단순 분기: expected 업데이트는 하위 gateway에서 처리
    return list(dict.fromkeys(next_nodes)), list(dict.fromkeys(taken_flows)), or_join_patch
```

**핵심 특징:**
- 모든 outgoing flows를 무조건 실행
- **expected 업데이트 없음**: 하위 Gateway에서 실제 선택이 일어날 때 처리

### 3. Inclusive Split

```python
# Inclusive Split
if _is_inclusive_split(defs, n.id):
    selected: List[str] = []
    defaults: List[str] = []
    for sf_id in n.outgoing:
        sf = defs.sequenceFlow[sf_id]
        ev = sequenceFlowConditionEvaluation.get(sf.id, None)
        if sf.defaultFlow and ev is None:
            defaults.append(sf_id)
        elif bool(ev):
            selected.append(sf_id)
    if not selected and defaults:
        selected = defaults
    for sf_id in selected:
        _emit(sf_id)
    
    # Inclusive Split의 선택된 flows에 대해 OR-Join expected 업데이트
    _update_or_join_expected_for_flows(defs, taken_flows, orJoinBlocks, or_join_patch)
    return list(dict.fromkeys(next_nodes)), list(dict.fromkeys(taken_flows)), or_join_patch
```

**Line-by-Line 분석:**

1. **조건 평가 (라인 4-11)**
   ```python
   for sf_id in n.outgoing:
       sf = defs.sequenceFlow[sf_id]
       ev = sequenceFlowConditionEvaluation.get(sf.id, None)
       if sf.defaultFlow and ev is None:
           defaults.append(sf_id)
       elif bool(ev):
           selected.append(sf_id)
   ```
   - 각 outgoing flow의 조건 검사
   - default flow와 조건 만족 flow를 구분

2. **Default 처리 (라인 12-13)**
   ```python
   if not selected and defaults:
       selected = defaults
   ```
   - 선택된 flow가 없으면 default flows 사용

3. **실행 및 업데이트 (라인 14-18)**
   ```python
   for sf_id in selected:
       _emit(sf_id)
   
   # Inclusive Split의 선택된 flows에 대해 OR-Join expected 업데이트
   _update_or_join_expected_for_flows(defs, taken_flows, orJoinBlocks, or_join_patch)
   ```
   - 선택된 flows만 실행
   - **중요**: 선택된 flows에 대해서만 expected 계산

### 4. Exclusive Split

```python
# Exclusive Split
if _is_exclusive_split(defs, n.id):
    chosen = None
    default_sf = None
    for sf_id in n.outgoing:
        sf = defs.sequenceFlow[sf_id]
        if sf.defaultFlow:
            default_sf = sf_id
        elif sequenceFlowConditionEvaluation.get(sf.id, False):
            chosen = sf_id
            break
    if not chosen and default_sf:
        chosen = default_sf
    if chosen:
        _emit(chosen)
    
    # Exclusive Split의 선택된 flow에 대해 OR-Join expected 업데이트
    _update_or_join_expected_for_flows(defs, taken_flows, orJoinBlocks, or_join_patch)
    return list(dict.fromkeys(next_nodes)), list(dict.fromkeys(taken_flows)), or_join_patch
```

**핵심 특징:**
- 첫 번째 조건 만족 flow 선택 (early break)
- 선택된 flow가 없으면 default flow 사용
- **단일 flow만 실행**: 정확한 expected 계산 보장

### 5. Inclusive Join

```python
# Inclusive Join (arrived/expected는 patch를 통해 호출측 상태에 반영)
if _is_inclusive_join(defs, n.id):
    # 조인이 발화되어 '완료'로 들어왔다는 전제에서, 조인 통과 토큰 방출
    for sf_id in n.outgoing:
        _emit(sf_id)
    return list(dict.fromkeys(next_nodes)), list(dict.fromkeys(taken_flows)), or_join_patch
```

**처리 로직:**
- 조인이 이미 발화되었다는 전제하에 모든 outgoing flows 실행
- expected/arrived 관리는 호출측에서 patch 적용으로 처리

## 상태 관리 및 패치 시스템

### 패치 구조

```python
or_join_patch: Dict[str, dict] = defaultdict(lambda: {"expectedAdd": set(), "arrivedAdd": set()})
```

**구조 설명:**
- `expectedAdd`: 이번 실행에서 expected에 추가할 incoming flows
- `arrivedAdd`: 이번 실행에서 arrived에 추가할 incoming flows

### 패치 적용 예시

```python
# 호출측에서 패치 적용
for jref, updates in patch.items():
    state['inclusiveJoinContext'][jref]['expected'].update(updates['expectedAdd'])
    state['inclusiveJoinContext'][jref]['arrived'].update(updates['arrivedAdd'])

# OR-Join 발화 조건 검사
join_ctx = state['inclusiveJoinContext'][join_id]
if join_ctx['expected'].issubset(join_ctx['arrived']):
    # OR-Join 발화 가능
    complete_ex(defs, state, join_id, {}, blocks)
```

## 실행 시나리오 예시

### 시나리오: 복합 프로세스

```
Start → ParallelSplit → [
    Branch1: InclusiveSplit → [TaskA, TaskB] → InclusiveJoin
    Branch2: ExclusiveSplit → [TaskC, TaskD] → InclusiveJoin  
    Branch3: TaskE → InclusiveJoin
]
```

### 단계별 실행 과정

1. **Start 완료**
   ```python
   next_nodes = ['parallel_split']
   patch = {}  # 일반 노드이지만 frontier 아님
   ```

2. **ParallelSplit 완료**
   ```python
   next_nodes = ['inclusive_split1', 'exclusive_split2', 'task_e']
   taken_flows = ['sf2', 'sf3', 'sf4']
   patch = {}  # Parallel Split은 expected 업데이트 안함
   ```

3. **InclusiveSplit1 완료 (TaskA, TaskB 선택)**
   ```python
   next_nodes = ['task_a', 'task_b']
   taken_flows = ['sf5', 'sf6']
   patch = {
       'inclusive_join': {
           'expectedAdd': {'sf9', 'sf10'},  # TaskA, TaskB → Join
           'arrivedAdd': set()
       }
   }
   ```

4. **ExclusiveSplit2 완료 (TaskC 선택)**
   ```python
   next_nodes = ['task_c']
   taken_flows = ['sf7']
   patch = {
       'inclusive_join': {
           'expectedAdd': {'sf11'},  # TaskC → Join만 (TaskD 제외!)
           'arrivedAdd': set()
       }
   }
   ```

5. **TaskA 완료**
   ```python
   next_nodes = ['inclusive_join']
   taken_flows = ['sf9']
   patch = {
       'inclusive_join': {
           'expectedAdd': set(),
           'arrivedAdd': {'sf9'}  # OR-Join에 도착
       }
   }
   ```

6. **최종 상태**
   ```python
   expected = {'sf9', 'sf10', 'sf11', 'sf13'}  # 실제 선택된 경로만
   arrived = {'sf9', 'sf10', 'sf11', 'sf13'}   # 모든 토큰 도착
   # expected ⊆ arrived → OR-Join 발화 가능!
   ```

## 핵심 장점

### 1. 정확성
- **동적 계산**: 실제 실행된 경로만 추적
- **복합 구조 지원**: 중첩된 Gateway들의 정확한 처리

### 2. 성능
- **정적 사전 계산**: Region과 Frontier는 한 번만 계산
- **필요시에만 업데이트**: 실제 선택된 flows에 대해서만 처리

### 3. Stateless 설계
- **순수 함수**: 외부 상태 변경 없음
- **패치 기반**: 호출측이 원하는 방식으로 상태 적용

### 4. 확장성
- **모듈러 설계**: Gateway별 독립적 처리 로직
- **커스터마이즈 가능**: 새로운 Gateway 타입 쉽게 추가

이 BlockFinder 시스템은 BPMN Inclusive-OR Join의 복잡한 동기화 문제를 효율적이고 정확하게 해결하는 완전한 솔루션을 제공합니다. 