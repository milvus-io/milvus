// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.

#pragma once

#include "Aggregate.h"
#include "folly/CancellationToken.h"

namespace milvus::exec {

std::unique_ptr<Aggregate>
CreatePercentileAggregate(DataType input_type,
                          const std::string& field_name,
                          const folly::CancellationToken& cancel_token = {});

void
registerPercentileAggregate();

}  // namespace milvus::exec
