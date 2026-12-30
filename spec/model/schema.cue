package model

import "list"

_elementIDs: [for id, _ in elements {id}]

// 仕様書のどこから写したか。section は lines の行の上で最も近い見出し、lines は module.file の行番号
#Source: {
	section: string
	lines:   [...int]
}

// 項目の出どころ。複数の節から写したときは、節ごとに並べる
#Sources: #Source | [#Source, #Source, ...#Source]

// ほかの項目の名指し。to は項目の位置 (e.g. "rules.search-mode")、part は項目の中の部分 (e.g. "steps.descend"、"kinds.リーフノード"、"rows.LE"、"cases.1"、"otherwise")
// as は名指しの種類。uses は指す先の内容を使う、refines は指す先の場合の 1 つ・例外・細目を定める、follows は指す先の後に行う、precedes は指す先の前に行う、
// next は結果が流れの進み先を指す先のステップに変える。from は名指しが自分の項目のどの部分から出ているか (part と同じ指し方)
#Link: {
	to:    string
	part?: string
	from?: string
	as:    *"uses" | "refines" | "follows" | "precedes" | "next"
}

// 項目の中の文にある数量。part は項目の中のどの文か (e.g. "statement"、"cases.1"、"conditions.2"、"notes.1"。名指しの part と同じ指し方)
// subject は何の量か、op は value との関係 (比べ方か増減。"~" は value に近づく)、value は数か式、rounding は丸め、given は値が成り立つ前提 (e.g. "16 KB のページ")
#Quantity: {
	part?:     string
	subject:   string
	op:        *"=" | "!=" | ">" | ">=" | "<" | "<=" | "+" | "-" | "*" | "/" | "~"
	value:     number | string
	unit?:     string
	rounding?: "floor" | "ceil" | "round"
	given?:    string
}

// 項目に付く理由など。kind は because (理由)、purpose (目的・ねらい)、use (用途)、consequence (帰結)、when は理由が成り立つ条件
#Reason: {
	part?: string
	kind:  *"because" | "purpose" | "use" | "consequence"
	text:  string
	when?: string
}

// ラッチの操作。action は acquire (取る)、release (解放する)、hold (持ち続ける)。on は対象 (e.g. "B+Tree レベル"、"リーフノード")
// mode は種類 (仕様書が述べないときは書かない)、at は取る時点、until は持つ期間
#Latch: {
	part?:  string
	action: *"acquire" | "release" | "hold"
	on:     string
	mode?:  "S" | "SX" | "X"
	// mode 以上の強さで取るとき
	orStronger?: bool
	at?:         string
	until?:      string
}

// 文に添える欄。actor は動作の主体、recipient は動作の相手
_annotated: {
	quantities?: [...#Quantity]
	reasons?:    [...#Reason]
	latches?:    [...#Latch]
	actor?:      string
	recipient?:  string
}

// 結果。動作や結果が複数あるときは、仕様書が述べる順に並べる
#Result: string | [string, string, ...string]

// 例。part は項目の中のどの文の例か。steps の計算は、式と値を分けて書く
#Example: {
	title?: string
	part?:  string
	given:  string
	steps?: [...(string | {
		// 計算した値が何の量か
		subject?: string
		// 式。仕様書が式を述べず値だけを述べるときは書かない
		expression?: string
		// 式の値。式が不等式のときは書かない
		equals?: number | string
		// 不等式から導く結論 (e.g. "アンダーフローしている")
		concludes?: string
	})]
	result:   #Result
	reasons?: [...#Reason]
}

#Ref: {
	kind:   "module" | "sdr"
	target: string
}

// MySQL と違うことの印。true は項目の全体が違うこと、並びは項目の中の違う部分 (名指しの part と同じ指し方)
// 印の無い項目と、並びに無い部分は、MySQL と同じ
#DiffersFromMySQL: true | [string, ...string]

// 印の付いた項目について、MySQL がどうするか。画面に MySQL との違いを出す項目だけに書く。part は項目の中のどの違う部分のことか
#InMySQL: {
	part?: string
	text:  string
}

// 構成要素に付く項目に共通の欄。on は項目を当てる場面
_item: {
	of: string
	if !list.Contains(_elementIDs, of) {
		_ofIsElement: error("unknown element: \(of)")
	}
	_annotated
	on?:               string
	source:            #Sources
	notes?:            [...string]
	examples?:         [...#Example]
	refs?:             [...#Ref]
	links?:            [...#Link]
	differsFromMySQL?: #DiffersFromMySQL
	inMySQL?:          [...#InMySQL]
}

// 構成要素の種類と属性。note は名前に添えた補足、values は取りうる値、when は持つ条件
#Property: {
	summary?: string
	note?:    string
	values?:  [...string]
	when?:    string
}

#Element: {
	_annotated
	name:    string
	parent?: string
	if parent != _|_ {
		if !list.Contains(_elementIDs, parent) {
			_parentIsElement: error("unknown element: \(parent)")
		}
	}
	boundary: bool | *false
	// operation は、操作が使うもので、ページの中に場所を持たない。書かないもののうち、boundary でないものは B+Tree を形作る
	role?:    "operation"
	summary?: string
	// 構成要素が存在する期間
	lifetime?: string
	kinds?: [string]:      #Property
	attributes?: [string]: #Property
	source?:           #Sources
	refs?:             [...#Ref]
	links?:            [...#Link]
	differsFromMySQL?: #DiffersFromMySQL
	inMySQL?:          [...#InMySQL]
}

// 構成要素の間の関連。kind は関連の種類で、次の順に当て、最初に当てはまるものにする
//   - composes: to を自分の部分として持つ (位置で指していても、部分ならこれにする)
//   - aggregates: 別の構成要素のページにある to を束ねる
//   - references: to の位置か、to のルートノードの位置を持つ
//   - uses: to の操作や値を使う、to の数や大きさを控える、または to をまたいで働く
#Relation: {
	kind: "composes" | "aggregates" | "references" | "uses"
	from: string
	to:   string
	if !list.Contains(_elementIDs, from) {
		_fromIsElement: error("unknown element: \(from)")
	}
	if !list.Contains(_elementIDs, to) {
		_toIsElement: error("unknown element: \(to)")
	}
	label?: string
	// from の 1 つに対する to の個数
	count?:            number | string
	source:            #Sources
	links?:            [...#Link]
	differsFromMySQL?: #DiffersFromMySQL
	inMySQL?:          [...#InMySQL]
}

// name は「名前: 説明」の名前。cases は説明の中の条件と場合分け
#Responsibility: {
	_item
	does:  bool
	name?: string
	text:  string
	cases?: [...{
		when: string
		then: #Result
	}]
}

#Term: {
	_item
	name:       string
	definition: string
}

// sequence は claim が述べる順の並び
#Rationale: {
	_item
	claim:     string
	because?:  [...string]
	sequence?: [...string]
}

// trigger は流れのきっかけ (2 つ以上なら並べる)、target は流れの対象、yields は流れが求めるもの
#Flow: {
	_item
	name:     string
	trigger?: string | [string, string, ...string]
	target?:  string
	yields?:  string
	_stepID:  or([for id, _ in steps {id}])
	steps: [string]: {
		_annotated
		kind:  "action" | "decision"
		mode?: "optimistic" | "pessimistic"
		// ステップを行う時点 (e.g. "次の mini-transaction")
		phase?: string
		links?: [...#Link]
		if kind == "action" {
			text:   string
			notes?: [...string]
			next?:  _stepID
		}

		// 仕様書が片方の先だけを述べる分岐は、述べている方だけを書く
		if kind == "decision" {
			question: string
			yes?:     _stepID
			no?:      _stepID
		}
	}
}

// 下限と上限。仕様書が片方だけを述べるときは、述べている方だけを書く
#Bounds: {
	min?:  number | string
	max?:  number | string
	unit?: string
}

// on は規則を当てる場面
#Rule: {
	_item
	shape: "invariant" | "decision-table" | "ordered-trial" | "formula" | "lookup" | "reaction"
	if shape == "invariant" {
		statement: string
		// statement が順序を述べるときの、順の並び
		sequence?: [...string]
		// statement が式や不等式を述べるときの、式の項
		terms?: [...{
			term:    string
			meaning: string
		}]
		bounds?: #Bounds
		exceptions?: [...{
			when:      string
			statement: string
			bounds?:   #Bounds
		}]
	}
	if shape == "decision-table" {
		hitPolicy:  "first" | "unique"
		conditions: [...string]
		// 条件の式の項
		terms?: [...{
			term:    string
			meaning: string
		}]
		rows: [...{
			when:   [...("yes" | "no" | "any")]
			then:   #Result
			_cells: len(when) & len(conditions)
		}]
	}
	if shape == "ordered-trial" {
		cases: [...{
			when: string
			then: #Result
		}]
		otherwise: #Result
	}
	if shape == "formula" {
		name: string
		// 式の結果が表すもの
		meaning?:   string
		expression: string
		rounding?:  "floor" | "ceil" | "round"
		terms?: [...{
			term:    string
			meaning: string
		}]
	}
	if shape == "lookup" {
		name:   string
		keys:   [...string]
		values: [...string]
		rows: [...{
			key:         [...string]
			value:       [...string]
			_keyCells:   len(key) & len(keys)
			_valueCells: len(value) & len(values)
			notes?:      [...string]
			examples?:   [...#Example]
			byteOrder?:  "big" | "little"
		}]
		otherwise?: string
	}
	if shape == "reaction" {
		on:    string
		when?: string
		then:  #Result
	}
}

// 欄の位置。数は base からのバイトの位置。構造で書くときは、offset が base からのバイトの位置、offsets が複数のバイトにまたがるときの各バイトの位置、
// bits が offset のバイト (offsets のときは並べたバイト) の中のビットの範囲 (e.g. "上位 4")、order が base から数えた順番、after と before が隣の欄の名前
#Position: number | string | {
	offset?:  number
	offsets?: [...number]
	bits?:    string
	order?:   number
	after?:   string
	before?:  string
}

// given は配置の前提 (e.g. "16 KB のページ")、direction は欄が base から並ぶ向き
// 欄の when は欄を持つ条件か書く条件、until は可変の欄が終わる位置、parts は欄の内訳 (bits は欄の中のビットの範囲、value は置く値)、
// grows は可変の欄が伸びる向き、values は値と意味、flags は印と意味
#Layout: {
	_item
	name:       string
	base:       string
	given?:     string
	byteOrder?: "big" | "little"
	direction?: "forward" | "backward"
	fields: [...{
		name: string
		// 欄に置く構成要素
		element?: string
		if element != _|_ {
			if !list.Contains(_elementIDs, element) {
				_elementIsElement: error("unknown element: \(element)")
			}
		}
		at:         #Position
		size?:      number | string
		unit:       "byte" | "bit"
		meaning?:   string
		when?:      string
		until?:     string
		byteOrder?: "big" | "little"
		grows?:     "forward" | "backward"
		parts?: [...{
			name:   string
			size?:  number | string
			unit?:  "byte" | "bit"
			bits?:  string
			value?: number | string
		}]
		values?: [string]: string
		flags?: [string]:  string
	}]
}

#Reference: {
	source: #Source
	title:  string
	url:    string
}

// 仕様書にあってモデルに入れない行と、その理由。part があるときは、行のうち part に書いた部分だけを入れない
#Excluded: {
	lines:  [...int]
	part?:  string
	reason: string
}

module: {
	name: string
	// 仕様書のファイル。リポジトリの直下からのパス
	file:    string
	summary: string
	source:  #Source
}
elements: [string]:         #Element
relations: [string]:        #Relation
responsibilities: [string]: #Responsibility
terms: [string]:            #Term
rationales: [string]:       #Rationale
flows: [string]:            #Flow
rules: [string]:            #Rule
layouts: [string]:          #Layout
references: [string]:       #Reference
excluded: [string]:         #Excluded
