package ontology_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/xiant10/t10-modkit/ontology"
	"github.com/xiant10/t10-modkit/ontology/testdata/ledgermod"
)

// The agent tools of agent-ontology-tools: links on get, _links, titles, q and
// total, variants and descriptions, lean actions, _activity and _withdraw
// (specs: ontology/agent-tools, ontology/objects, ontology/descriptor,
// ontology/actions).

func (w *world) toolAs(ctx context.Context, name string, c ledgermod.Caller, args any) (map[string]any, bool) {
	w.t.Helper()
	for _, tool := range w.m.Registry.Tools() {
		if tool.Name == name {
			raw, _ := json.Marshal(args)
			out := tool.Run(ctx, c, "agent:sales-assistant", raw)
			isErr, _ := out["isError"].(bool)
			return out, isErr
		}
	}
	w.t.Fatalf("no tool %s", name)
	return nil, false
}

func grantOf(actions ...string) context.Context {
	return ontology.WithAgentGrant(context.Background(), func(a string) bool { return slices.Contains(actions, a) })
}

func TestSearchQAndTotal(t *testing.T) {
	w := newWorld(t)
	for i := range 72 {
		w.m.AddDeal(w.rep, w.account, fmt.Sprintf("Bulk %02d", i), 1, "")
	}
	// 73 of the rep's deals, one page of 50, and a total over the page.
	a := w.call("POST", "/v1/objects/deal/search", w.as(w.rep), map[string]any{"limit": 50})
	a.want(t, 200, "")
	if n := len(a.body["objects"].([]any)); n != 50 || a.body["total"] != float64(73) || a.body["total_capped"] != false {
		t.Fatalf("page of %d, total %v, capped %v", n, a.body["total"], a.body["total_capped"])
	}
	// The next page counts the same.
	b := w.call("POST", "/v1/objects/deal/search", w.as(w.rep), map[string]any{"limit": 50, "cursor": a.body["next_cursor"]})
	if n := len(b.body["objects"].([]any)); n != 23 || b.body["total"] != float64(73) {
		t.Fatalf("second page of %d, total %v", n, b.body["total"])
	}
	// Scope counts: the rival sees only their own deal.
	if c := w.call("POST", "/v1/objects/deal/search", w.as(w.rival), map[string]any{}); c.body["total"] != float64(1) {
		t.Fatalf("rival's total %v", c.body["total"])
	}
	// q matches the text-search properties, ignoring case, with the filter too.
	q := w.call("POST", "/v1/objects/deal/search", w.as(w.rep), map[string]any{"q": "line 2"})
	if objs := q.body["objects"].([]any); len(objs) != 1 || get(objs[0].(map[string]any), "title") != "Line 2 upgrade" || q.body["total"] != float64(1) {
		t.Fatalf("q: %s", q.raw)
	}
	// A type with no text search refuses q.
	w.call("POST", "/v1/objects/stakeholder/search", w.as(w.rep), map[string]any{"q": "wang"}).want(t, 400, "filter_not_allowed")
	// The agent's search takes q, and counts with the fallback where a type has no Count.
	out, isErr := w.tool("sales_search", w.rep, map[string]any{"type": "deal", "q": "BULK 0", "limit": 5})
	if isErr || toolData(t, out)["total"] != float64(10) {
		t.Fatalf("agent q: %s", toolText(out))
	}
	out, _ = w.tool("sales_search", w.rep, map[string]any{"type": "stakeholder", "limit": 1})
	if toolData(t, out)["total"] != float64(1) {
		t.Fatalf("fallback count: %s", toolText(out))
	}
}

func TestTotalIsCapped(t *testing.T) {
	w := newWorld(t)
	for i := range ontology.MaxTotal + 5 {
		w.m.AddDeal(w.rep, w.account, fmt.Sprintf("Many %04d", i), 1, "")
	}
	a := w.call("POST", "/v1/objects/deal/search", w.as(w.rep), map[string]any{"limit": 10})
	if a.body["total"] != float64(ontology.MaxTotal) || a.body["total_capped"] != true {
		t.Fatalf("total %v, capped %v", a.body["total"], a.body["total_capped"])
	}
}

func TestTitlesNameReferences(t *testing.T) {
	w := newWorld(t)
	// The deal's account is the module's own object, named for the rep.
	a := w.call("GET", "/v1/objects/deal/"+w.deal, w.as(w.rep), nil)
	if get(a.body, "titles", "sales:account:"+w.account) != "Example Works" {
		t.Fatalf("titles: %s", a.raw)
	}
	// A manager, who can't see the rep's account, gets no title for it.
	m := w.call("GET", "/v1/objects/deal/"+w.deal, w.as(w.manager), nil)
	if titles, _ := m.body["titles"].(map[string]any); titles["sales:account:"+w.account] != nil {
		t.Fatalf("manager sees the account's title: %s", m.raw)
	}
	// Another module's reference is named through the module's Titles.
	w.call("POST", "/v1/actions/ticket.send/apply", w.as(w.rep), map[string]any{"object": dealRef(w.deal), "revision": w.revision(w.rep, dealRef(w.deal)),
		"params": map[string]any{"title": "Quote"}}).want(t, 200, "")
	links := w.call("GET", "/v1/objects/deal/"+w.deal+"/links/tickets", w.as(w.rep), nil)
	ticket := links.body["objects"].([]any)[0].(map[string]any)["ref"].(string)
	_, _, ticketID, _ := ontology.SplitRef(ticket)
	w.m.SetTicketWorkItem(ticketID, "collab:work_item:wi_1")
	out, _ := w.tool("sales_search", w.rep, map[string]any{"type": "ticket"})
	obj := toolData(t, out)["objects"].([]any)[0].(map[string]any)
	if get(obj, "titles", "collab:work_item:wi_1") != "Work item wi_1" {
		t.Fatalf("foreign title: %v", obj)
	}
}

func TestVariantsAndDescriptions(t *testing.T) {
	w := newWorld(t)
	p := pack
	p.Fields = append(slices.Clone(pack.Fields), ledgermod.Field{Key: "tier", Name: "Tier", NameZh: "等级", Description: "The partner's tier with us.", Variant: "partner"})
	w.m.SetPack("t1", p)
	partner := w.m.AddStakeholder(w.rep, w.account, "Li", "13900000000", map[string]string{"tier": "gold"})
	w.m.SetStakeholderType(partner, "partner")
	contact := w.m.AddStakeholder(w.rep, w.account, "Zhao", "13700000000", map[string]string{"tier": "stray"})

	out, _ := w.tool("sales_describe", w.rep, map[string]any{})
	d := toolData(t, out)
	if d["tool_prefix"] != "sales" || get(d, "object_types", "stakeholder", "variant_by") != "type" ||
		get(d, "tenant", "object_types", "stakeholder", "properties", "tier", "variant") != "partner" ||
		get(d, "tenant", "object_types", "stakeholder", "properties", "tier", "description") != "The partner's tier with us." ||
		get(d, "object_types", "deal", "text_search") == nil {
		t.Fatalf("describe: %s", toolText(out))
	}
	if got := get(w.call("GET", "/v1/objects/stakeholder/"+partner, w.as(w.rep), nil).body, "properties", "tier"); got != "gold" {
		t.Fatalf("partner's tier: %v", got)
	}
	if props := get(w.call("GET", "/v1/objects/stakeholder/"+contact, w.as(w.rep), nil).body, "properties").(map[string]any); props["tier"] != nil {
		t.Fatalf("a contact carries a partner's field: %v", props)
	}

	// A variant on a type with no variant_by, and descriptions too long.
	core := w.m.Registry.Core()
	if err := ontology.CheckTenant(core, ontology.Tenant{ObjectTypes: map[string]ontology.TenantType{
		"deal": {Properties: map[string]ontology.Property{"x": {Type: ontology.Text, Variant: "big"}}}}}); err == nil {
		t.Fatal("a variant without variant_by was accepted")
	}
	long := strings.Repeat("a", ontology.MaxDescription+1)
	if err := ontology.CheckTenant(core, ontology.Tenant{ObjectTypes: map[string]ontology.TenantType{
		"stakeholder": {Properties: map[string]ontology.Property{"x": {Type: ontology.Text, Description: long}}}}}); err == nil {
		t.Fatal("a long description was accepted")
	}
}

func TestCheckRefusesBadTextSearchAndVariants(t *testing.T) {
	base := func() ontology.Descriptor {
		return ontology.Descriptor{Module: "x", Version: 1, ObjectTypes: map[string]ontology.ObjectTypeInfo{"thing": {Label: "Thing", LabelZh: "东西", Title: "name",
			Properties: map[string]ontology.Property{
				"name":  {Type: ontology.String},
				"phone": {Type: ontology.String, Sensitivity: ontology.Contact},
				"size":  {Type: ontology.Integer},
				"about": {Type: ontology.Ref, To: ontology.AnyType},
			}}}, ActionTypes: map[string]ontology.ActionTypeInfo{}}
	}
	if err := ontology.CheckCore(base()); err != nil {
		t.Fatalf("a ref to any type is refused: %v", err)
	}
	for name, change := range map[string]func(*ontology.ObjectTypeInfo){
		"sensitive text search": func(o *ontology.ObjectTypeInfo) { o.TextSearch = []string{"phone"} },
		"integer text search":   func(o *ontology.ObjectTypeInfo) { o.TextSearch = []string{"size"} },
		"variant_by not enum":   func(o *ontology.ObjectTypeInfo) { o.VariantBy = "name" },
		"core variant": func(o *ontology.ObjectTypeInfo) {
			o.Properties["size"] = ontology.Property{Type: ontology.Integer, Variant: "big"}
		},
	} {
		d := base()
		o := d.ObjectTypes["thing"]
		change(&o)
		d.ObjectTypes["thing"] = o
		if ontology.CheckCore(d) == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestAnyTypeRefFilter(t *testing.T) {
	props := map[string]ontology.Property{"about": {Type: ontology.Ref, To: ontology.AnyType}}
	if _, e := ontology.DecodeSearch([]byte(`{"filter":{"property":"about","op":"eq","value":"sales:deal:d1"}}`), props, ontology.Sort{}, true, nil); e != nil {
		t.Fatalf("eq on a ref to any type: %v", e)
	}
	if _, e := ontology.DecodeSearch([]byte(`{"filter":{"property":"about","op":"eq","value":"deal d1"}}`), props, ontology.Sort{}, true, nil); e == nil || e.Code != "invalid_request" {
		t.Fatalf("a value that isn't a reference: %v", e)
	}
}

func TestGetShowsLinksAndLeanActions(t *testing.T) {
	w := newWorld(t)
	for i := range 7 {
		w.addRecord(w.rep, w.deal, "拜访", fmt.Sprintf("met %d", i), fmt.Sprintf("k-%d", i))
	}
	out, isErr := w.tool("sales_get", w.rep, map[string]any{"ref": dealRef(w.deal)})
	if isErr {
		t.Fatal(toolText(out))
	}
	d := toolData(t, out)
	if get(d, "links", "records", "total") != float64(7) || len(get(d, "links", "records", "objects").([]any)) != ontology.LinkLimit {
		t.Fatalf("records link: %v", get(d, "links", "records"))
	}
	stake := get(d, "links", "stakeholders", "objects").([]any)[0].(map[string]any)
	if get(d, "links", "stakeholders", "total") != float64(1) || stake["title"] != "Wang" || get(stake, "link", "role") != "决策人" {
		t.Fatalf("stakeholders link: %v", get(d, "links", "stakeholders"))
	}
	if get(d, "links", "tickets", "total") != float64(0) {
		t.Fatalf("tickets link: %v", get(d, "links", "tickets"))
	}
	// Get lists every action an agent may use, with reasons, and never a never one.
	var actions []string
	for _, a := range d["actions"].([]any) {
		actions = append(actions, a.(map[string]any)["action"].(string))
	}
	if slices.Contains(actions, "deal.set_discount") || !slices.Contains(actions, "record.add") {
		t.Fatalf("get's actions: %v", actions)
	}
	// Search lists only what the person may take now.
	out, _ = w.tool("sales_search", w.manager, map[string]any{"type": "deal"})
	for _, o := range toolData(t, out)["objects"].([]any) {
		for _, a := range o.(map[string]any)["actions"].([]any) {
			if a.(map[string]any)["allowed"] != true || a.(map[string]any)["action"] == "deal.set_discount" {
				t.Fatalf("lean actions: %v", o)
			}
		}
	}
	// The route keeps the full list.
	r := w.call("POST", "/v1/objects/deal/search", w.as(w.rep), map[string]any{})
	if n := len(r.body["objects"].([]any)[0].(map[string]any)["actions"].([]any)); n != 4 {
		t.Fatalf("route actions: %d", n)
	}

	// _links pages a link.
	out, isErr = w.tool("sales_links", w.rep, map[string]any{"ref": dealRef(w.deal), "link": "records", "limit": 5})
	page := toolData(t, out)
	if isErr || len(page["objects"].([]any)) != 5 || page["next_cursor"] == nil || page["total"] != float64(7) {
		t.Fatalf("links page: %s", toolText(out))
	}
	out, _ = w.tool("sales_links", w.rep, map[string]any{"ref": dealRef(w.deal), "link": "records", "limit": 5, "cursor": page["next_cursor"]})
	if n := len(toolData(t, out)["objects"].([]any)); n != 2 {
		t.Fatalf("second links page: %d", n)
	}
	if out, isErr := w.tool("sales_links", w.rep, map[string]any{"ref": dealRef(w.other), "link": "records"}); !isErr || !strings.HasPrefix(toolText(out), "not_found") {
		t.Fatalf("another rep's deal: %v", out)
	}
	if out, isErr := w.tool("sales_links", w.rep, map[string]any{"ref": dealRef(w.deal), "link": "nope"}); !isErr || !strings.HasPrefix(toolText(out), "unknown_link") {
		t.Fatalf("an unknown link: %v", out)
	}
}

func TestActivityAndWithdraw(t *testing.T) {
	w := newWorld(t)
	ref := dealRef(w.deal)
	agent := grantOf("sales:read", "sales:propose", "sales:act")

	// A draft and an applied record.
	out, isErr := w.toolAs(agent, "sales_propose", w.rep, map[string]any{"action": "ticket.send", "object": ref, "params": map[string]any{"title": "Quote"}})
	if isErr {
		t.Fatal(toolText(out))
	}
	draft := toolData(t, out)["proposal"].(string)
	out, isErr = w.toolAs(agent, "sales_act", w.rep, map[string]any{"action": "record.add", "object": ref, "revision": 1,
		"params": map[string]any{"kind": "拜访", "summary": "met"}, "request_id": "req-act-0001"})
	if isErr {
		t.Fatal(toolText(out))
	}
	undoID := get(toolData(t, out), "undo", "id").(string)

	out, _ = w.toolAs(agent, "sales_activity", w.rep, map[string]any{})
	act := toolData(t, out)
	drafts, done := act["drafts"].([]any), act["done"].([]any)
	if len(drafts) != 1 || get(drafts[0].(map[string]any), "id") != draft || get(drafts[0].(map[string]any), "title") != "Line 2 upgrade" {
		t.Fatalf("drafts: %v", drafts)
	}
	if len(done) != 1 || get(done[0].(map[string]any), "undo_id") != undoID {
		t.Fatalf("done: %v", done)
	}
	// Nobody else's.
	out, _ = w.toolAs(agent, "sales_activity", w.rival, map[string]any{})
	if a := toolData(t, out); len(a["drafts"].([]any)) != 0 || len(a["done"].([]any)) != 0 {
		t.Fatalf("rival's activity: %v", a)
	}

	// Undoing needs sales:act.
	if out, isErr := w.toolAs(grantOf("sales:read", "sales:propose"), "sales_withdraw", w.rep, map[string]any{"undo_id": undoID}); !isErr || !strings.HasPrefix(toolText(out), "forbidden") {
		t.Fatalf("undo without act: %v", out)
	}
	// Not for another person.
	if out, isErr := w.toolAs(agent, "sales_withdraw", w.rival, map[string]any{"undo_id": undoID}); !isErr || !strings.HasPrefix(toolText(out), "not_found") {
		t.Fatalf("another person's undo: %v", out)
	}
	n := len(w.m.Records())
	out, isErr = w.toolAs(agent, "sales_withdraw", w.rep, map[string]any{"undo_id": undoID})
	if isErr || len(w.m.Records()) != n+1 || w.m.Records()[n].Undoes == "" {
		t.Fatalf("withdraw: %v", out)
	}
	if out, isErr := w.toolAs(agent, "sales_withdraw", w.rep, map[string]any{"undo_id": undoID}); !isErr || !strings.HasPrefix(toolText(out), "undone") {
		t.Fatalf("withdraw twice: %v", out)
	}

	// What the person applied themselves isn't the agent's to take back.
	own := w.call("POST", "/v1/actions/record.add/apply", w.as(w.rep), map[string]any{"object": ref, "revision": w.revision(w.rep, ref),
		"params": map[string]any{"kind": "拜访", "summary": "mine"}}, "Idempotency-Key", "own-0001")
	if out, isErr := w.toolAs(agent, "sales_withdraw", w.rep, map[string]any{"undo_id": get(own.body, "undo", "id")}); !isErr || !strings.HasPrefix(toolText(out), "not_found") {
		t.Fatalf("withdraw the person's own: %v", out)
	}

	// Past the window.
	out, _ = w.toolAs(agent, "sales_act", w.rep, map[string]any{"action": "record.add", "object": ref, "revision": w.revision(w.rep, ref),
		"params": map[string]any{"kind": "拜访", "summary": "late"}, "request_id": "req-act-0002"})
	late := get(toolData(t, out), "undo", "id").(string)
	w.clock.add(48 * time.Hour)
	if out, isErr := w.toolAs(agent, "sales_withdraw", w.rep, map[string]any{"undo_id": late}); !isErr || !strings.HasPrefix(toolText(out), "undo_expired") {
		t.Fatalf("past the window: %v", out)
	}

	// A draft is dismissed, and then it's closed.
	if out, isErr := w.toolAs(agent, "sales_withdraw", w.rep, map[string]any{"proposal_id": draft}); isErr {
		t.Fatalf("dismiss: %v", out)
	}
	if out, isErr := w.toolAs(agent, "sales_withdraw", w.rep, map[string]any{"proposal_id": draft}); !isErr || !strings.HasPrefix(toolText(out), "proposal_closed") {
		t.Fatalf("dismiss twice: %v", out)
	}
	if out, isErr := w.toolAs(agent, "sales_withdraw", w.rep, map[string]any{}); !isErr || !strings.HasPrefix(toolText(out), "invalid_arguments") {
		t.Fatalf("neither ID: %v", out)
	}
}
