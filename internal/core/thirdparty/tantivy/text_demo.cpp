#include "text_demo.h"

int
main() {
    RunTextDemo({"football, basketball, pingpang",
                 "swimming, football",
                 "Avatar",
                 "Action, Adventure, Fantasy, Science Fiction",
                 "Ingenious Film Partners, Twentiesth Century Fox",
                 "Sam Worthington as Jack Sully"},
                {{"football", 0b000011},
                 {"basketball", 0b000001},
                 {"swimming", 0b000010},
                 {"basketball, swimming", 0b000011},
                 {"avatar", 0b000100},
                 {"science fiction", 0b001000, true},
                 {"fiction science", 0, true}});
}
