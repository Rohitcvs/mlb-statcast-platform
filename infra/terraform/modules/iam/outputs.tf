output "pipeline_role_arn" {
  value = aws_iam_role.pipeline.arn
}

output "analyst_role_arn" {
  value = aws_iam_role.analyst.arn
}

output "ci_plan_role_arn" {
  value = try(aws_iam_role.ci_plan[0].arn, null)
}
